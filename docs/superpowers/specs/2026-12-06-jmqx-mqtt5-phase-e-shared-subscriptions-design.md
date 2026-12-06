# jmqx MQTT v5 Phase E：共享订阅设计

- **状态**: 已实现并通过验收（2026-12-06）
- **日期**: 2026-12-06
- **范围**: jmqx-broker、jmqx-cluster
- **依赖**: Phase A（会话生命周期）、Phase C（订阅选项与重叠订阅合并）、Phase D（诊断与属性持久化）
- **路线图**: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`

## 1. 目标与非目标

### 1.1 目标

1. **共享订阅解析与校验**：识别 `$share/{shareName}/{filter}`，校验 ShareName 与基础 filter；非法 filter 按 per-filter SUBACK `0x8F` 拒绝。
2. **组内负载均衡**：同一 `(shareName, baseFilter)` 组内按在线成员轮询，每条消息只投递给一个在线成员。
3. **集群感知**：组跨节点分布；发布节点按组轮询选择本地或远程节点，远程节点再在本地成员中轮询一个。
4. **在线语义**：离线成员不参与选路、不写入离线队列；共享订阅不投递 retained。
5. **能力宣告**：v5 CONNACK `Shared Subscription Available = 1`。
6. **与既有机制一致**：QoS 0/1/2、Subscription Identifier、Retain As Published、ACL、订阅配额、会话销毁清理、Will 发布均按既定语义工作。
7. **v3 兼容**：v3 客户端也可使用 `$share/...`（EMQX 兼容扩展）；v3 无 No Local 选项与能力宣告。

### 1.2 非目标

- 共享组的全局公平调度（跨多个发布节点不共享游标；只保证单发布节点内按组轮询）。
- 按消费者积压/延迟做负载感知选路（仅轮询）。
- 共享成员的离线消息排队与重投。
- retained 消息在共享-only 节点间的复制。
- 集群共享投递的确认、重试或至少一次保证（best-effort）。
- 修复普通订阅 `a/#` 不匹配父级 `a` 等既有主题匹配语义问题。
- MQTT `$` 命名空间匹配规则（`#` 不匹配 `$SYS/...`）的补齐；共享订阅沿用现有 broker 匹配语义。

## 2. 设计决策

| 决策 | 结论 |
| --- | --- |
| 共享注册表 | 独立 `SharedSubscriptionRegistry`，不进入普通 `TopicRegistry` |
| 共享 filter 存储 | 会话索引存完整 `$share/{shareName}/{filter}`；注册表按 `(shareName, baseFilter)` 分组 |
| 组内选路 | 每组成员游标轮询，跳过离线/已退订成员 |
| 集群选路 | 源节点每组一个节点游标；候选 = 本地（有在线成员时）+ 远程节点；`PUBLISH_SHARED` 定向发送 |
| 集群保证 | best-effort；目标节点无成员或不存在时丢弃并记指标，不重选、不广播 |
| retained | 共享订阅不触发 retained 下发，也不把共享 filter 计入 retained 合并 |
| 非法 `$share` | v5 per-filter SUBACK `0x8F`，v3 回退 `0x80`；不影响同报文其他 filter |
| No Local=1 | v5 Protocol Error，DISCONNECT `0x82`（`0x8F` 只用于 filter 结构非法） |
| ACL | 按 baseFilter 鉴权 |
| 集群订阅路由同步 | 复用 `SUBSCRIBE` 事件携带完整 filter，接收端解析后写入独立共享路由表 |

## 3. 架构总览

```text
SUBSCRIBE $share/g/sensor/+
   │
   ▼
SubscribeProcessor
   ├─ SharedTopicFilter.status/parse
   │     ├─ INVALID ──► SUBACK 0x8F
   │     └─ SHARED  ──► ACL(baseFilter)
   ├─ session.putSubscription(fullFilter)
   ├─ SharedSubscriptionRegistry.register((g, sensor/+), session)
   ├─ 不写 TopicRegistry；不生成 retained 投递
   └─ cluster SUBSCRIBE(fullFilter) ──► 其他节点共享路由表

PUBLISH sensor/1
   │
   ▼
PublishProcessor
   ├─ 普通 fan-out：TopicRegistry（共享 filter 不在其中）
   ├─ QoS2：PUBLISH 只计数；PUBREL 时再 fan-out
   └─ SharedSubscriptionDispatcher
         ├─ 本地匹配组：registry.match(topic)
         ├─ 集群匹配组：cluster.resolveSharedRoutes(topic)
         ├─ 每组选候选：LOCAL + 远程节点，组游标轮询
         ├─ LOCAL  ──► registry.select(group) ──► 一个在线成员
         └─ REMOTE ──► ClusterMessage(PUBLISH_SHARED, targetNode,
                                      shareName, shareFilter)
                           │
                           ▼
                    目标节点 ClusterReceiver
                           └─ PublishProcessor ──► deliverLocal（仅共享）
```

## 4. 解析与校验

### 4.1 `SharedTopicFilter`

新增 `plus.jmqx.broker.mqtt.topic.SharedTopicFilter`：

```java
public final class SharedTopicFilter {

    public static final String PREFIX = "$share/";

    public enum Status { NOT_SHARED, SHARED, INVALID }

    public record Parsed(String shareName, String baseFilter) {}

    public static Status status(String filter);
    public static Parsed parse(String filter);          // NOT_SHARED/INVALID 返回 null
    public static boolean isShared(String filter);      // 结构上以 $share/ 开头
    public static boolean isValidFilter(String filter); // 基础 filter 语法
}
```

### 4.2 规则

- 只有以 `$share/` 开头的 filter 才进入共享解析；`server/$share/g/f` 是普通 filter。
- 去掉 `$share/` 后必须存在第一个 `/`：
  - 前缀部分为 ShareName，必须非空且不含 `/`、`+`、`#`；
  - 后缀部分为 baseFilter，必须非空；
  - baseFilter 不得再以 `$share/` 开头（禁止嵌套共享订阅）。
- baseFilter 语法校验：
  - `#` 只能作为最后一个层级，且必须是完整层级；
  - `+` 必须占据完整层级；
  - 不允许 `\u0000`。
- 普通订阅不新增语法校验，保持现有宽松行为。

### 4.3 用例

| filter | 结果 |
| --- | --- |
| `$share/g/sensor/+` | 合法，`shareName=g`，`baseFilter=sensor/+` |
| `$share/g/#` / `$share/g/+` | 合法 |
| `$share/g/a/#` | 合法 |
| `$share/` / `$share/g` / `$share//f` / `$share/g/` | 非法 |
| `$share/g+/f` / `$share/g#/f` | 非法 |
| `$share/g/$share/h/f` | 非法（嵌套） |
| `$share/g/a/#/b`、`$share/g/a+` | 非法（基础 filter 语法） |
| `sensor/#`、`server/$share/g/f` | 非共享 |

## 5. 本地数据结构与选路

### 5.1 `SharedSubscriptionRegistry`

新增接口 `plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry`：

```java
public interface SharedSubscriptionRegistry {

    record SharedKey(String shareName, String baseFilter) {}

    record Selection(MqttSession session, Subscription subscription) {}

    void register(SharedKey key, MqttSession session);

    void unregister(SharedKey key, MqttSession session);

    void removeSession(MqttSession session);

    List<SharedKey> match(String topicName);

    Selection select(SharedKey key);

    boolean hasMembers(SharedKey key);

    boolean hasOnlineMember(SharedKey key);

    int count();
}
```

默认实现 `plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry`。

### 5.2 内部结构

- `ConcurrentHashMap<SharedKey, Group> groups`：
  - `Group.members` 使用 `CopyOnWriteArrayList<MqttSession>`（写少读多），`addIfAbsent` 去重；
  - `Group.cursor` 为 `AtomicInteger`，仅在本组选中本地成员时推进；
- `ConcurrentHashMap<MqttSession, Set<SharedKey>> sessionGroups`：会话反查，`removeSession` 的成本与会话共享订阅数成正比；
- 匹配树：复用 `TreeNode`，其中注册内部类 `SharedSubscribeTopic extends SubscribeTopic`：
  - `topicFilter = baseFilter`，`session = 成员会话`，额外字段 `shareName`；
  - 覆写 `equals/hashCode`，把 `shareName` 纳入相等性，避免同一会话在同一 baseFilter 的不同共享组之间冲突；
  - `QoS` 不参与匹配：注册时使用会话索引中的授予 QoS，移除时相等性不包含 QoS；
  - 独立 `TreeNode root`，不经过 `TopicFilter.getSubscribeByTopic` 的 `compareQos` 映射，保证返回对象仍是 `SharedSubscribeTopic`；
- 匹配结果缓存：`topic -> List<SharedKey>` 的 LRU（上限 2048），任何注册/退订/`removeSession` 时清空；
- `match` 流程：查缓存 → `root.getSubscribeByTopic(topic)` → 转成 `SharedKey` → 写缓存。匹配语义与普通订阅树一致。

### 5.3 选路

`select(key)`：

1. 取 `Group`，为空返回 `null`；
2. 用 `cursor.getAndIncrement()` 对成员数取模得到起点；
3. 从起点扫描最多一圈，返回第一个满足以下条件的成员：
   - `session.getStatus() == ONLINE`；
   - `session.getSubscription(fullFilter) != null`；
4. 返回 `Selection(session, subscription)`；无可用成员返回 `null`。

`hasOnlineMember(key)` 使用同样的条件但不推进游标。

`fullFilter(key) = "$share/" + shareName + "/" + baseFilter`。

### 5.4 生命周期

- 成员**不在会话离线时移除**：离线期间保留注册项，`select` 动态跳过；重连后自动恢复参与轮询，无需额外恢复钩子。
- 会话销毁时 `removeSession(session)` 移除其全部共享成员关系；组内成员为空时从 `groups` 删除。
- 同一会话重复订阅同一完整 filter：会话索引替换，注册表 `addIfAbsent` 去重。
- 同一会话在同一 baseFilter 的不同共享组：`SharedSubscribeTopic` 的 `shareName` 保证两条注册项独立。

## 6. 订阅流程

### 6.1 `SubscribeProcessor`

`evaluateSubscriptions` 每个 filter：

1. `Status status = SharedTopicFilter.status(filter)`；
2. `INVALID` → v5 reason code `0x8F`，v3 回退 `0x80`；不做 ACL、不授予；
3. `SHARED` → `Parsed parsed = SharedTopicFilter.parse(filter)`；ACL 使用 `parsed.baseFilter()`；
4. `NOT_SHARED` → ACL 使用原 filter；
5. `GrantedSubscription` 增加 `SharedTopicFilter.Parsed shared` 字段；
6. `Subscription` 对象仍以完整 filter 构造并写入会话索引。

`applySubscribeResult`：

- 普通订阅：先 `session.putSubscription`，再 `TopicRegistry.registrySubscribeTopic`（保持现有顺序与回滚语义）；
- 共享订阅：先 `session.putSubscription`，再 `SharedSubscriptionRegistry.register`；**不写 `TopicRegistry`**；
- `planRetained` 只接受 `shared == null` 的授予项；共享订阅不参与 retained 的触发、QoS 合并与 SID 合并；
- `newFilters` 仍使用完整 filter，集群订阅事件发送完整 filter；
- 回滚：
  - 共享项未销毁且存在旧订阅：`unregister` 后按旧订阅重新 `register`，并恢复会话索引；
  - 共享项无旧订阅：`unregister` 并移除会话索引；
  - 普通项保持现有逻辑。

`No Local` 校验：

- v5 SUBSCRIBE 中任一 `$share/...` 项的 `option.isNoLocal() == true` → 发送 DISCONNECT `0x82`（Protocol Error），不处理本报文；
- 该校验在异步 ACL 之前完成（解析 Subscription Identifier 之后、`aclExecutor.supply` 之前）；
- v3 无 No Local 选项，不触发。

### 6.2 `UnsubscribeProcessor`

- `removeSubscriptions` 增加 `SharedSubscriptionRegistry` 参数；
- 每个 filter：
  - 合法共享 → `sharedRegistry.unregister(key, session)`；
  - 非共享 → 原 `TopicRegistry.removeSubscribeTopic`；
  - 结构非法共享 → 不存在的订阅，仅按会话索引返回 `0x11`；
- `session.removeSubscription(fullFilter)` 决定 reason code（存在 `0x00`，不存在 `0x11`）；
- 集群退订：
  - 普通 filter 保持现有“成功即退订”行为（既有语义，不在本阶段改动）；
  - 共享 filter 仅当 `!sharedRegistry.hasMembers(key)` 时发送集群退订，避免同节点其他成员仍在使用时提前移除路由。

### 6.3 会话销毁

`DefaultSessionManager` 构造器增加 `SharedSubscriptionRegistry` 与 `SharedSubscriptionDispatcher` 两个参数，由 `AbstractReceiveContext` 注入同一实例；测试可传入独立实例。

`DefaultSessionManager.destroyInternal`：

1. 保留 `topicFilters = session.subscriptionFilters()` 快照；
2. `topicRegistry.clear(session)`；
3. `sharedRegistry.removeSession(session)`；
4. `session.clearSubscriptions()`；
5. 对每个 filter 发送集群退订：
   - 共享 filter：解析成功且 `sharedRegistry.hasMembers(key) == false` 才发送；
   - 普通 filter：保持现有逻辑。

### 6.4 `TopicRegistry` 小修正

`DefaultTopicRegistry.removeSubscribeTopic` 改为 `get` 后移除，不再对未知 filter 使用 `computeIfAbsent`，避免共享 filter 经过 `clear(session)` 时留下空集合。

## 7. 发布流程

### 7.1 `SharedSubscriptionDispatcher`

新增 `plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher`，每个 `ReceiveContext` 一个实例：

```java
public final class SharedSubscriptionDispatcher {

    public SharedSubscriptionDispatcher(MqttConfiguration config,
                                        ClusterRegistry clusterRegistry,
                                        SharedSubscriptionRegistry sharedRegistry);

    public int dispatch(MqttPublishMessage message, MqttSession publisher,
                        PublishProperties properties, Long expiryAtMillis,
                        boolean clustered);

    public int countMatches(String topicName);

    public void deliverLocal(SharedKey key, MqttPublishMessage message,
                             PublishProperties properties, Long expiryAtMillis);
}
```

- `dispatch` 返回“至少有一个候选节点的组数”，用于 PUBACK/PUBREC 的 `0x00` vs `0x10`；
- `countMatches` 只做匹配与候选判断，不做选路、不发送；
- 节点游标：`ConcurrentHashMap<SharedKey, AtomicInteger>`，每组独立；
- `clustered == true`（集群收到的普通 PUBLISH）时返回 0，不做共享扇出：共享投递只能由发布源节点或定向 `PUBLISH_SHARED` 触发，避免每个收到普通集群消息的节点各投递一份；
- 非 MQTT 上下文或测试可传 `null` config：此时集群发送直接跳过，本地投递不受影响。

### 7.2 候选与选路

对每个匹配组：

```text
candidates = []
if (sharedRegistry.hasOnlineMember(key)) candidates.add(LOCAL)
candidates.addAll(remoteNodes(key) 排序后，排除本节点)
if candidates 为空：跳过
index = floorMod(nodeCursor(key).getAndIncrement(), candidates.size())
candidate = candidates.get(index)
if candidate == LOCAL:
    deliverLocal(key, ...)
else:
    sendShared(key, candidate, ...)
```

- `remoteNodes(key)` 来自 `ClusterRegistry.resolveSharedRoutes(topic)`；集群未启用时为空；
- 远程节点集合排序保证候选顺序稳定，轮询可复现；
- 选中 LOCAL 后本地成员选择使用 `SharedSubscriptionRegistry.select` 的组游标；
- 选中远程节点后，目标节点的本地成员选择使用目标节点自己的组游标。

### 7.3 本地投递

`deliverLocal`：

1. `Selection selection = sharedRegistry.select(key)`；为 `null` 时记 `shared_no_member` 并返回；
2. `SubscriptionDelivery.planForSubscription(selection.session(), selection.subscription(), publishQos, publishRetain)`；
3. 返回 `null`（会话已离线、报文标识耗尽）时记相应指标并返回；
4. 用 `MessageUtils.wrapPublishMessage(..., expiryAtMillis, now)` 包装；
5. `session.write(message, deliveryQos > 0)`。

`SubscriptionDelivery.planForSubscription` 新增静态方法：

```java
public static Delivery planForSubscription(MqttSession session,
                                           Subscription subscription,
                                           MqttQoS publishQos,
                                           boolean publishRetain)
```

- 仅接受 `ONLINE` 会话；
- 下发 QoS = `min(publishQos, subscription.grantedQos)`；
- packetId：QoS>0 时 `session.generateMessageId()`，失败返回 `null` 并记 `packet_id_exhausted`；
- retain = `subscription.isRetainAsPublished() && publishRetain`；
- SID：`subscription.subscriptionIdentifier()` 非空时通过 `subscriptionIdentifiers` 生成；
- 不检查 No Local（共享订阅禁止 No Local）。

### 7.4 QoS 0/1

`PublishProcessor.processAuthorized` 成功分支在普通 `send(...)` 之后调用 `dispatch(...)`：

- QoS1 PUBACK reason code = `publishSuccessReasonCode(topics.size() + sharedGroups)`；
- QoS0 忽略返回值；
- 定向发布（`wrapper.getClientId() != null`）不调用 `dispatch`；
- 集群来源普通 PUBLISH（`session.getIsCluster() == true && wrapper.getClustered() == true`）不调用 `dispatch`；
- 服务端 API 发布（`ClusterSession` 且 `clustered == false`）调用 `dispatch`。

### 7.5 QoS 2

- PUBLISH 阶段：
  - 缓存成功、`acceptPublish`、普通集群扩散、回 PUBREC；
  - PUBREC 前调用 `countMatches(topic)`，reason code 使用 `topics.size() + sharedGroups`；
  - 不选路、不投递共享成员。
- PUBREL 阶段：
  - `CommonProcessor` 完成普通 fan-out 后调用 `dispatch(...)`；
  - 共享选路与投递均在 PUBREL 之后发生，保持 QoS2 “PUBREL 前不投递”语义；
  - 集群共享目标在 PUBREL 时才发送 `PUBLISH_SHARED`。
- `session.getIsCluster() == true` 的集群消息不进入 QoS2 缓存路径；共享目标消息只做 `deliverLocal`。

### 7.6 `PUBLISH_SHARED` 目标节点

`PublishProcessor.processAuthorized` 在 `wrapper.getSharedGroup() != null` 时优先处理：

1. 不调用 `acceptPublish`（不触发 `onPublish`、不写 retained）；
2. 不调用 `spreadCluster`；
3. 不执行普通 `TopicRegistry` fan-out；
4. 调用 `dispatcher.deliverLocal(sharedGroup.key(), message, properties, expiryAtMillis)`；
5. 无本地在线成员时记 `shared_no_member`，消息丢弃（best-effort）。

### 7.7 Will

`DefaultSessionManager.publishWill`：

- 普通订阅 fan-out 仅在 `targets` 非空时执行；
- 无论普通 `targets` 是否为空，都对共享注册表调用 `dispatcher.dispatch(source, session, willProperties, expiryAtMillis, false)`；
- 共享 Will 的集群投递走同一 best-effort `PUBLISH_SHARED` 路径；
- 普通 Will 的集群扩散保持现状（Phase D 已记录残余），本阶段不扩展。

## 8. 集群协议

### 8.1 消息模型

`HeapMqttMessage` 增加：

```java
private String shareName;    // PUBLISH_SHARED 使用
private String shareFilter;  // baseFilter
```

`ClusterMessage` 增加：

```java
private String targetNode;   // PUBLISH_SHARED 的定向节点
```

`ClusterMessage.ClusterEvent` 增加 `PUBLISH_SHARED`。

新增 `plus.jmqx.broker.mqtt.message.SharedGroup`：

```java
public record SharedGroup(String shareName, String filter) {
    public SharedSubscriptionRegistry.SharedKey key() {
        return new SharedSubscriptionRegistry.SharedKey(shareName, filter);
    }
}
```

`MessageWrapper` 增加字段 `private SharedGroup sharedGroup;`。

### 8.2 `ClusterRegistry`

接口增加默认方法：

```java
record SharedRoute(String shareName, String filter, Set<String> nodeIds) {}

default void subscribeSharedTopic(String shareName, String filter, String nodeId) {}
default void unsubscribeSharedTopic(String shareName, String filter, String nodeId) {}
default List<SharedRoute> resolveSharedRoutes(String topic) { return List.of(); }
```

`DefaultClusterRegistry` 使用默认空实现。

### 8.3 `ScubeClusterRegistry`

新增与普通路由隔离的结构：

- `Map<SharedKey, Set<String>> sharedTopicNodes`；
- `Map<String, Set<SharedKey>> sharedPrefixIndex`；
- `Map<String, Map<String, Set<SharedKey>>> sharedMatchCache`（前缀分桶 + LRU，与 `matchCache` 同风格）；
- `subscribeSharedTopic` / `unsubscribeSharedTopic` 更新上述结构并失效对应前缀缓存；
- `resolveSharedRoutes(topic)`：
  1. 按 `topic` 首层前缀取候选 filter：同前缀、`#`、`+`、空前缀；
  2. 用 `TopicMatcher.matches(baseFilter, topic)` 校验；
  3. 汇总为 `SharedRoute`，节点集合排除本节点；节点集合为空的组不返回；
- 节点 REMOVED：`removeSharedRouteByNode(nodeId)` 清理该节点的全部共享路由并重建索引；
- `shutdown()` 清理新增结构。

`TopicMatcher` 新增于 `plus.jmqx.broker.mqtt.topic`，实现与 `TreeNode` 一致的 `+`/`#` 匹配语义；`ScubeClusterRegistry` 的普通 `matchFilter` 不改动，仅共享路由使用 `TopicMatcher`。

### 8.4 路由同步

`ClusterReceiver`：

- `SUBSCRIBE` 事件：
  - `SharedTopicFilter.parse(fullFilter)` 非空 → `subscribeSharedTopic(shareName, baseFilter, nodeId)` 或 `unsubscribeSharedTopic(...)`；
  - `SharedTopicFilter.status(fullFilter) == INVALID` → 记 warn 并忽略（源节点已校验，正常不会出现）；
  - 非共享 → 现有 `subscribeTopic/unsubscribeTopic`。
- `PUBLISH` / `PUBLISH_TARGET` / `PUBLISH_SHARED` 统一走 `messageDispatcher.dispatch`；
- `getMqttMessage`：
  - `PUBLISH_TARGET` 设置 `wrapper.clientId`；
  - `PUBLISH_SHARED` 设置 `wrapper.sharedGroup = new SharedGroup(heap.shareName, heap.shareFilter)`；
  - 两者互斥；`PUBLISH_SHARED` 不设置 `clientId`。

### 8.5 定向发送

`ClusterMessage.targetNode` 优先于其他路由解析：

- `ScubeClusterRegistry.resolveTargetNode`：`targetNode != null` 直接返回；
- `spreadMessage`：
  - `target == localNodeId` → `Mono.empty()`；
  - `PUBLISH_SHARED` → `sendToMemberExact`：找不到成员时记 `shared_route_missing`，**不退化广播**；
  - 其他定向事件 → 现有 `sendToMember`（保留广播回退）；
- `PUBLISH_SHARED` 缺失 targetNode：记 warn + `shared_route_missing`，丢弃。

### 8.6 发送构造

`SharedSubscriptionDispatcher.sendShared`：

```java
HeapMqttMessage heap = HeapMqttMessage.builder()
        .timestamp(System.currentTimeMillis())
        .clientId(publisherClientId)
        .message(JacksonUtil.dynamic(new String(
                MessageUtils.copyReleaseByteBuf(message.payload()), StandardCharsets.UTF_8)))
        .topic(topic)
        .retain(message.fixedHeader().isRetain())
        .qos(message.fixedHeader().qosLevel().value())
        .properties(properties.withSubscriptionIdentifiers(List.of()))
        .shareName(key.shareName())
        .shareFilter(key.baseFilter())
        .build();

ClusterMessage clusterMessage = new ClusterMessage(heap, PUBLISH_SHARED);
clusterMessage.setTargetNode(targetNode);
SchedulerTasks.subscribeOnCluster(
        NamespaceContextHolder.get(config.getClusterConfig().getNamespace(),
                config.getClusterConfig().getNode()),
        clusterRegistry.spreadPublishMessage(clusterMessage)).subscribe();
```

- 每组的每个远程目标各构造一条消息；
- `properties` 剥离发布端 Subscription Identifier；
- 绝对过期时间随属性透传，目标节点 `ClusterReceiver` 按发送时间戳折算剩余值（Phase D 逻辑）。

## 9. 与现有机制的交互

| 机制 | 共享订阅行为 |
| --- | --- |
| Retained | 订阅共享不投递 retained；`Retain Handling` 不生效；共享-only 节点不复制普通 retained 状态 |
| 离线队列 | 离线成员不参与选路，不写 `SessionMessage` |
| QoS | 下发 QoS = `min(发布 QoS, 授予 QoS)`；QoS2 在 PUBREL 后投递 |
| Subscription Identifier | 选中成员的 SID 在投递时追加；v3 目标自动忽略 |
| RAP | 按选中成员的 `Retain As Published` 决定下发 retain 标志 |
| No Local | 共享订阅禁止 No Local=1；v5 断开 `0x82` |
| 普通 + 共享重叠 | 同一会话可能收到普通一份 + 共享一份 |
| 多个共享组重叠 | 每条消息每组各一份；同一会话在多个组时可能收到多份 |
| ACL | 按 baseFilter 鉴权 |
| 订阅配额 | 完整 filter 计 1 个订阅 |
| 会话接管 | 会话对象不变，共享成员关系保留；离线期间跳过，重连后自动恢复 |
| Will | 共享成员可收到 Will；普通 Will 集群扩散保持现状 |
| v3 | 支持 `$share/...`；无能力宣告、无 No Local、无 SID |

## 10. 能力、指标与日志

### 10.1 CONNACK

- `ServerCapabilities.DEFAULTS` 与 `from(MqttConfiguration)` 的 `sharedSubscriptionAvailable` 改为 `true`；
- 旧 `MqttMessageBuilder.connectAckMessage` 重载通过 `ServerCapabilities.defaults()` 同步宣告 1；
- 文档与测试断言更新为 1。

### 10.2 指标

复用 `MetricsManager.recordDroppedMessage`：

| reason | 触发 |
| --- | --- |
| `shared_no_member` | 本地组无在线成员或选路后掉线 |
| `shared_route_missing` | `PUBLISH_SHARED` 目标节点不存在 |
| `shared_subscription_invalid` | SUBACK `0x8F` |
| `packet_id_exhausted` | 共享 QoS>0 投递无法分配报文标识 |
| `message_expired` | 复用现有过期路径 |

### 10.3 日志

- DEBUG：共享组注册/退订、共享路由增删；
- WARN：集群收到非法共享 filter、`PUBLISH_SHARED` 缺 targetNode；
- 不在投递热路径打 INFO，避免日志风暴。

## 11. 性能与容量

- **无共享订阅快路径**：`dispatch` 先查本地 `match`（空）与集群共享路由（空），无额外堆分配；目标为每次发布增加两次空索引查找。
- **有共享订阅**：`TreeNode` 匹配 + LRU 缓存；复杂度与普通订阅树一致，约为 O(topic 层级 + 命中组数)。
- **组内选路**：最坏 O(成员数) 扫描一圈以跳过离线成员；在线场景通常 O(1)。
- **集群**：每组每条消息最多一条定向 `PUBLISH_SHARED`；路由解析使用前缀索引 + LRU。
- **内存**：每组一个 `Group` + 每个成员一个 `SharedSubscribeTopic`；`removeSession` 按会话反查清理。
- **基准门槛**：无共享订阅场景 `MqttLoadBenchmarkTest` 中位数 ≥ 90% 基线。

## 12. 测试策略

### 12.1 单元测试

| 测试类 | 覆盖 |
| --- | --- |
| `SharedTopicFilterTest` | 合法/非法边界、非共享、嵌套、通配符位置 |
| `DefaultSharedSubscriptionRegistryTest` | 精确/`+`/`#` 匹配、组内轮询、离线跳过、重复注册、退订、`removeSession`、缓存失效 |
| `SharedSubscriptionDispatcherTest` | 本地投递 QoS/SID/RAP、本地/远程候选混合、节点轮询、无成员指标、`clustered=true` 不扇出 |
| `SubscribeProcessorTest` | 0x8F、ACL baseFilter、无 retained、No Local 断开、共享注册/回滚 |
| `UnsubscribeProcessorTest` | 共享退订、最后成员才发集群退订 |
| `PublishProcessorTest` | 仅共享匹配时 PUBACK 0x00、`PUBLISH_SHARED` 仅本地投递、定向不扇出共享 |
| `CommonProcessorTest` | PUBREL 路径的共享扇出由 `Mqtt5SharedSubscriptionTest#qos2SharedDeliveryCompletesHandshake` 网络闭环覆盖 |
| `DefaultSessionManagerTest` | 销毁清理共享成员、最后成员集群退订、Will 共享投递 |
| `ServerCapabilitiesTest` / `MqttMessageBuilderTest` / `MqttProtocolCompatibilityTest` | CONNACK `Shared Subscription Available=1` |
| `ClusterMessageCodecTest` | `shareName/shareFilter/targetNode/PUBLISH_SHARED` Jackson 往返 |
| `ClusterReceiverTest` | `PUBLISH_SHARED` wrapper 字段、过期折算；`SUBSCRIBE` 共享路由分发由 `ScubeClusterRegistryTest` 与 `BootstrapTest#testSharedSubscriptionClusterRoundRobin` 覆盖 |
| `ScubeClusterRegistryTest` | 共享路由注册/解析/排除本节点/节点移除/定向发送 |

### 12.2 网络测试（jmqx-broker）

1. 两个客户端同组，N 次发布严格轮询；
2. 普通订阅者与共享成员都收到；
3. 一个共享成员离线后，在线成员接收全部；
4. 共享订阅不收到 retained；
5. Subscription Identifier 正确下发；
6. 非法 `$share` → SUBACK `0x8F`，同报文其他 filter 正常授予；
7. No Local=1 → DISCONNECT `0x82`；
8. v5 CONNACK `Shared Subscription Available=1`；
9. QoS1/QoS2 共享投递完成握手；
10. UNSUBSCRIBE 后停止接收；
11. 同一主题两个共享组各收到一份；
12. v3 客户端共享订阅可用。

### 12.3 集群测试（jmqx-cluster）

1. 两节点、每组一个成员，N 次发布两边均分且不重复；
2. 目标节点无成员时该组丢弃，其他组不受影响；
3. 跨节点 Subscription Identifier 由目标节点按本地订阅生成；
4. `PUBLISH_SHARED` 编解码与目标节点路由。

### 12.4 回归命令

```bash
mvn -pl jmqx-broker test
mvn -pl jmqx-broker -Djmqx.network.tests=true test
mvn -pl jmqx-broker -Djmqx.integration.tests=true test
mvn -pl jmqx-client -am -Djmqx.integration.tests=true test
mvn -pl jmqx-client -Dtest='*IT' test
mvn -pl jmqx-cluster test
```

## 13. 验收标准

1. `SharedTopicFilter` 边界用例全部通过。
2. 同组两个在线成员按发布顺序交替接收。
3. 离线成员不接收、不排队；重连后恢复轮询。
4. 共享订阅订阅时不收到 retained。
5. 非法共享 filter 返回 `0x8F`，不影响同报文其他 filter。
6. v5 No Local=1 断开 `0x82`。
7. CONNACK `Shared Subscription Available=1`。
8. QoS0/1/2 共享投递闭环，QoS2 在 PUBREL 后投递。
9. 集群两节点同组均分，目标节点缺失时不影响其他组。
10. 无共享订阅基准 ≥ 90% 基线。
11. 上述回归命令全部通过；集群集成全量中的 3 个既有测试隔离失败（固定 namespace/端口）经隔离复跑通过（见 §16.2），不构成本阶段回归。

## 14. 残余风险

- 集群 best-effort：目标节点退出、路由过期或成员离线时该组消息丢弃，不重选、不重投。
- 节点游标独立：多个发布源同时向同一组发布时，全局分布近似均匀而非严格公平。
- 会话离线但未销毁时集群共享路由仍指向该节点，可能被选中后丢弃。
- 混合版本集群不支持 `PUBLISH_SHARED`；滚动升级需先升级全部节点再启用共享订阅。
- 共享选路不考虑消费者积压，慢成员可能持续落后；没有组级背压。
- 普通 Will 的集群扩散仍不完整（Phase D 既有残余）；共享 Will 只走本阶段 best-effort 路径。
- 主题匹配沿用 broker 现有 `TreeNode` 语义，包括 `a/#` 不匹配父级 `a` 等既有行为；不在本阶段修复。
- retained 在共享-only 节点上的复制不完整，沿用“retained 只随普通订阅路由扩散”的现有模型。

## 15. 变更文件清单

### 15.1 新增

- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/SharedTopicFilter.java`
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/TopicMatcher.java`
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/SharedSubscriptionRegistry.java`
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/impl/DefaultSharedSubscriptionRegistry.java`
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SharedSubscriptionDispatcher.java`
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SharedGroup.java`

### 15.2 修改

- `SubscribeProcessor`：解析、ACL、授予/回滚、retained 跳过、No Local
- `UnsubscribeProcessor`：共享退订与集群退订条件
- `PublishProcessor`：QoS0/1 扇出、QoS2 计数、`PUBLISH_SHARED` 分支
- `CommonProcessor`：QoS2 PUBREL 共享扇出
- `DefaultSessionManager`：注册表/转发器注入、销毁清理、Will
- `SubscriptionDelivery`：`planForSubscription`
- `MessageWrapper`：`sharedGroup`
- `HeapMqttMessage`：`shareName` / `shareFilter`
- `ClusterMessage`：`targetNode` / `PUBLISH_SHARED`
- `ClusterRegistry`：共享路由默认方法
- `ScubeClusterRegistry`：共享路由表、解析、定向发送
- `ClusterReceiver`：共享订阅事件、`PUBLISH_SHARED`
- `ServerCapabilities`：宣告 1
- `ReceiveContext` / `AbstractReceiveContext`：注册表与转发器
- `DefaultTopicRegistry`：移除时不再创建空集合
- `jmqx-broker/README.md`、路线图与相关测试

### 15.3 不改动

- `jmqx-client`：订阅 API 直接透传 filter，无需修改。
- 普通订阅的主题匹配语义与集群普通过滤器路由。

---

## 16. 实现结果

> 本阶段按计划完成，原有设计决策不变；本节仅记录实际落地、验证数据与已知限制。

### 16.1 提交清单（按 Task）

实现提交：`1eb0610` 至 `5d24359`（含两端；分支 `dev`，未推送）：

| Task | 提交 |
| --- | --- |
| Task 1 共享订阅解析与主题匹配 | `1eb0610` feat(v5): 增加共享订阅解析与主题匹配；`d21a693` fix(v5): 共享订阅主题匹配改为迭代并补充边界测试 |
| Task 2 共享订阅注册表 | `2c01ea4` feat(v5): 增加共享订阅注册表；`e81bc69` test(v5): 补充共享订阅注册表精确匹配与缓存失效用例；`0c7e6ea` fix(v5): 加固共享订阅注册表并发与缓存一致性 |
| Task 3 集群消息模型 | `a2027af` feat(v5): 增加共享订阅集群消息模型；`5e228d3` fix(v5): 校验共享组消息字段并补集群模型测试 |
| Task 4 集群共享路由与 `PUBLISH_SHARED` 接收 | `5cfc16f` feat(v5): 增加集群共享订阅路由；`84035de` fix(v5): 加固集群共享路由并发与缓存一致性；`357a8a4` fix(v5): 修正共享路由墓碑语义与回归测试 |
| Task 5 投递计划与共享订阅分发器 | `3baa3e1` feat(v5): 增加共享订阅分发器；`1fdc7f5` fix(v5): 优化共享分发器快路径与失败指标；`350c98a` fix(v5): 修正共享分发器轮询游标重置 |
| Task 6 上下文注入与会话销毁清理 | `a85e161` feat(v5): 注入共享订阅注册表并清理会话成员；`ae3714a` test(v5): 覆盖共享订阅集群退订决策 |
| Task 7 SUBSCRIBE 解析、ACL 与注册 | `3e1ce89` feat(v5): 接入共享订阅 SUBSCRIBE 流程；`40b1d42` fix(v5): 收紧共享订阅回滚与 v3 拒绝码 |
| Task 8 UNSUBSCRIBE 共享退订 | `11fab1c` feat(v5): 接入共享订阅 UNSUBSCRIBE 流程；`b8ecfcc` fix(v5): 修正共享退订集群决策并补流程测试 |
| Task 9 PUBLISH 本地共享扇出与目标节点投递 | `4f4c420` feat(v5): 接入共享订阅 PUBLISH 扇出；`3fe5b36` fix(v5): 收紧共享订阅 PUBLISH 扇出 |
| Task 10 QoS2 PUBREL 扇出与 Will 共享投递 | `2ead9e3` feat(v5): 接入 QoS2 与 Will 共享投递；`7d52361` fix(v5): 加固 Will 共享投递 |
| Task 11 CONNACK 能力宣告与 README | `d6d6b30` feat(v5): 宣告共享订阅能力；`779a279` fix(v5): 修正共享订阅能力文档与断言 |
| Task 12 网络闭环测试 | `52d3566` test(v5): 增加共享订阅网络闭环测试；`4dea60c` fix(v5): 加固共享订阅网络测试 |
| Task 13 集群共享投递集成测试 | `4417d6a` test(v5): 增加集群共享订阅集成测试；`115255d` fix(v5): 加固集群共享订阅测试时序 |
| 最终加固 | `5d24359` fix(v5): 对齐共享订阅边界语义与文档 |

设计与计划提交：`e0dc718`（本设计文档）、`6c2b872`（实现计划）；验收与最终说明：`5fa6775`、`9de825f`、`dfa51e6`、`5d24359`、`dd0e7d0`。

### 16.2 测试结果

环境：`Darwin 27.2.0 arm64`、OpenJDK `17.0.17` LTS（Corretto）、Maven `3.9.12`、Apple M1 Max（10 核）、`kern.ipc.somaxconn=128`。

| 命令 | 结果 |
| --- | --- |
| `mvn -pl jmqx-broker test` | 469 run / 0 fail / 0 error / 84 skipped，BUILD SUCCESS |
| `mvn -pl jmqx-broker -Djmqx.network.tests=true test` | 首轮 12 个本地连接 5s 超时（`TcpClientConnect couldn't be started within 5000ms`）；隔离复跑 `MqttNetworkProtocolTest` 11/11、`Mqtt5SharedSubscriptionTest` 13/13 全绿；整套重跑 469 run / 0 fail / 7 skipped，BUILD SUCCESS |
| `mvn -pl jmqx-broker -Djmqx.integration.tests=true test` | 469 run / 0 fail / 78 skipped，BUILD SUCCESS（含 `MassiveConnectionTest` 10000 连接 / 0 错误） |
| `mvn -pl jmqx-client -am -Djmqx.integration.tests=true test` | 首轮 broker `MassiveConnectionTest` 出现 2 个连接错误（client 未执行）；`MassiveConnectionTest` 单独复跑 10000/0 通过；整套重跑 broker 469/0/78 + client 41/0/0，BUILD SUCCESS |
| `mvn -pl jmqx-client -Dtest='*IT' test` | 39 run / 0 fail / 4 skipped，BUILD SUCCESS（4 个跳过为需要第三方 Broker 的 `*ThirdPartyIT`） |
| `mvn -pl jmqx-cluster test` | 22 run / 0 fail / 9 skipped，BUILD SUCCESS |
| `mvn -pl jmqx-cluster -Djmqx.integration.tests=true test` | 22 run / 1 failure / 2 errors；`BootstrapTest#testSharedSubscriptionClusterRoundRobin`（10 条发布 5/5 均分）、`ScubeClusterRegistryTest` 9/9、`ClusterStressTest` 1/1 通过；失败项为既有测试隔离问题，隔离复跑 `clusterDispatcher01/02` 2/2 与 `MassiveConnectionTest` 1/1 均通过 |

说明：

- 网络测试首轮超时为运行环境抖动（本机 `somaxconn=128` + 全量测试同 JVM 连接压力），隔离复跑与整套重跑均通过，未修改任何测试阈值。
- 集群集成全量中 `BootstrapTest.clusterDispatcher01/02` 复用固定 namespace `jmqx-cluster` 的 node-1/node-2，与同 JVM 先前用例冲突；`MassiveConnectionTest` 固定端口与同 JVM 其他集群用例交错，出现 `Can't assign requested address`（macOS 临时端口耗尽）。两者均为既有测试隔离问题，与本阶段实现无关。
- 网络共享订阅 13/13；集群共享订阅两节点 5/5 均分且无重复。

### 16.3 无共享订阅基准

`MqttLoadBenchmarkTest`（QoS0、`bench.subscribers=10`、`bench.publishers=1`、`bench.messages=5000`、`bench.payloadBytes=32`、`bench.port=18830`，均为默认值）连续运行 3 次：

- 运行 1：6867 msg/s
- 运行 2：7455 msg/s
- 运行 3：7239 msg/s
- **中位数：7239 msg/s**

Phase D 基线（`284aaea`，7101 msg/s，同一默认参数）；中位数比值 **101.94%**，高于 90% 门槛（≥6391 msg/s，即 90% 基线取整）。未观察到共享匹配快路径带来的吞吐回退，本阶段无需性能优化改动。

### 16.4 残余风险 / 已知限制

1. **集群共享投递 best-effort**：目标节点无成员或退出时，该组消息丢弃，不重选、不回退广播；集群发送失败仅记录 debug 日志。
2. **订阅应用窗口**：`SubscribeProcessor` 的 apply 阶段先写会话索引、后注册共享注册表，二者之间没有共享锁；并发本地 UNSUBSCRIBE（不止集群退订/销毁）可能在两步之间移除索引项，留下“注册表 `hasMembers=true` 而会话无对应订阅”的窗口（根因已记录）。
3. **墓碑集合无上限**：`ScubeClusterRegistry.removedSharedNodes` 目前无上限，节点长期频繁上下线会累积；节点重新加入或 coordinator shutdown 时清理。
4. **构造器装配差异**：6 参 `DefaultSessionManager` 构造会自建独立的 `DefaultSharedSubscriptionRegistry`；7 参构造接受调用方提供的注册表并自建 dispatcher；两者都不会像 8 参构造那样由调用方显式注入同一注册表/分发器实例。生产路径使用 8 参构造；直接使用 6/7 参构造的自定义装配需自行保证共享注册表与 dispatcher 的一致性。
5. **主题树无裁剪**：`TreeNode` 无裁剪/压缩，长期大量短生命周期订阅的主题树节点会累积（共享树沿用同一实现）。
6. **沿用既有主题语义**：共享匹配沿用 broker 既有语义，`a/#` 不匹配父级 `a`，`$` 命名空间未与 `#` 隔离（Phase E 设计非目标）。
7. **集群 Will 不对称**：Will 可通过 `PUBLISH_SHARED` 投递到远程共享组，但普通订阅的 Will fan-out 仍只在本地节点（既有行为，本阶段未改变）。
8. **既有缺陷（Phase E 外）**：`MqttReceiveContext.handleDecoded` 在解码失败消息 `fixedHeader()` 为 null 时直接解引用，NPE 会掩盖真实解码错误并跳过 DISCONNECT/close 诊断路径；未在本阶段修复。
9. **集群成员瞬断丢失共享路由**：集群成员短暂 REMOVED→ADDED 会清空该节点的共享路由（`nodeRemoved` → `removeSharedRouteByNode`），而 `nodeAdded` 只清除墓碑，不恢复已清除的路由；节点上的持久会话客户端通常不会重新 SUBSCRIBE，且对已存在 filter 的幂等重订阅也不会重新宣告集群路由（`newFilters` 仅含新 filter），因此恢复需 Clean Start / 新建会话或 UNSUBSCRIBE 后重新 SUBSCRIBE，直到后续版本提供幂等重宣告。在此期间其他节点发布端不再选中该节点（best-effort 丢弃 / `shared_no_member`）。该行为与既有普通主题路由同步模型一致，Phase E 不做自动重同步。
10. **跨节点共享负载中转**：跨节点 `PUBLISH_SHARED` 沿用普通集群 PUBLISH 的 `String`/UTF-8 + `JacksonUtil.dynamic` 转换；形似 JSON 的负载会被重新序列化，非 UTF-8 二进制负载可能被破坏。这是既有传输限制，现由 `PUBLISH_SHARED` 继承。
