# jmqx MQTT v5 Phase C：订阅选项与重叠订阅合并设计

- **日期**: 2026-12-05
- **状态**: 已实现并通过验收（2026-12-05）
- **范围**: `jmqx-broker`；`jmqx-client` 不在本阶段
- **前置**: Phase B 能力协商与流控已完成（`8924055..f0364ef`）
- **路线图**: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md` §2

## 1. 目标与非目标

### 1.1 目标

1. MQTT 5 订阅选项：No Local、Retain As Published（RAP）、Retain Handling（0/1/2）。
2. Subscription Identifier：SUBSCRIBE 报文属性解析、会话内保存、下发 PUBLISH 时携带。
3. 重叠订阅合并：同一客户端多条匹配订阅只下发一条 PUBLISH，QoS 取最大、RAP 任一、标识符取并集。
4. CONNACK 宣告 Wildcard Subscription Available=1、Subscription Identifier Available=1。
5. v3 行为保持兼容；重叠订阅在 v3 下同样合并（协议允许，重复下发减少）。

### 1.2 非目标

- 共享订阅（Phase E）、完整 PUBLISH 属性持久化与 Message Expiry（Phase D）、增强认证（Phase F）。
- 服务端可配置关闭通配符/订阅标识符（本阶段固定为支持）。
- `jmqx-client` 的订阅选项 API。
- Subscription Identifier 跨进程重启的持久化（见 §13 残余）。

## 2. 架构与状态模型

```text
SUBSCRIBE ─► SubscribeProcessor
  ├─ 解析每 topic 的 MqttSubscriptionOption（v5）或默认值（v3）
  ├─ 解析报文级 Subscription Identifier（唯一、1..268435455）
  ├─ ACL / 授予 QoS = min(请求, maximumQos)
  ├─ 更新 MqttSession.subscriptions（filter → Subscription）
  ├─ 更新 TopicRegistry（SubscribeTopic: filter + session + qos 索引）
  └─ Retain Handling 决定是否下发保留消息（合并去重）

PUBLISH / Will / PUBREL ─► SubscriptionDelivery.plan(...)
  ├─ 按 MqttSession 分组匹配的 SubscribeTopic
  ├─ 从会话索引取 Subscription（选项/标识符）
  ├─ No Local 过滤 → 合并 max QoS / RAP 任一 / ID 并集
  └─ 每会话一条：在线发送或离线入队
```

状态归属：

- `MqttSession`：`Map<String, Subscription>` 为订阅选项与标识符的唯一事实源。
- `TopicRegistry`：仍只存 `SubscribeTopic`（filter/session/qos）用于主题匹配；不承载选项语义。
- `Subscription`：不可变值对象，重订阅整体替换。
- 扇出合并策略集中在 `SubscriptionDelivery`，避免 `PublishProcessor` / `CommonProcessor` / Will 路径三份实现漂移。

## 3. 订阅状态与注册

### 3.1 `Subscription`（新增）

位置：`jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/Subscription.java`

```java
public final class Subscription {
    private final String topicFilter;
    private final MqttQoS grantedQos;
    private final boolean noLocal;
    private final boolean retainAsPublished;
    private final MqttSubscriptionOption.RetainedHandlingPolicy retainHandling;
    private final Integer subscriptionIdentifier; // null = 未设置
}
```

- 不可变；`equals` 仅按 `topicFilter`（同一会话内 filter 唯一）。
- 提供 `withGrantedQos(...)` 供降级/测试使用。

### 3.2 `MqttSession`

- 用 `Map<String, Subscription> subscriptions`（`ConcurrentHashMap`）替换现有 `Set<SubscribeTopic> topics`。
- 方法：`getSubscription(filter)`、`putSubscription(Subscription)` 返回旧值、`removeSubscription(filter)`、`subscriptionCount()`、`subscriptionFilters()`。
- 非持久会话清理、destroy 清理都改为清空 subscriptions，并按 filter 移除 registry。

### 3.3 SUBSCRIBE 处理（`SubscribeProcessor`）

1. 取 `maximumQos`，解析报文级属性：
   - `SUBSCRIPTION_IDENTIFIER` 在 `MqttMessageIdAndPropertiesVariableHeader.properties()` 中；
   - v5 下必须至多一个且值在 1..268435455，否则 DISCONNECT 0x82 并终止；
   - v3 不读取。
2. 每个 `MqttTopicSubscription`：
   - v5 使用 `option()` 的 No Local / RAP / Retain Handling；
   - v3 使用 Netty 默认值（`onlyFromQos`，NL/RAP=false，RH=0）；
   - 授予 QoS = `min(请求 QoS, maximumQos)`；
   - ACL 拒绝沿用现有 SUBACK 原因码。
3. 订阅上限：只有 filter 原先不在会话索引中才计入 `maxTopicSubscriptions`；重订阅不占新配额。
4. 应用结果（在 control 线程）：
   - `boolean existed = session.getSubscription(filter) != null`（RH=1 判定用，必须在 put 之前记录）；
   - `session.putSubscription(new Subscription(...))`；重订阅整体替换旧值：未携带标识符时清除旧标识符，未声明的选项按本次报文默认值生效；
   - registry：直接覆盖写入新项，**不再先移除旧项**，避免重订阅过程中出现 registry 可见空窗；由于 `SubscribeTopic.equals` 仅含 filter+session，`Set.add` 不替换已存在项，registry 中的 QoS 可能保留旧值。该 QoS 非权威，投递以会话索引授予 QoS 为准（见 §5）；
   - 集群订阅广播仅对真正新增的 filter 发送（重订阅不发）。
5. SUBACK 原因码保持现有格式：授予 QoS 0/1/2 或拒绝码。

### 3.4 UNSUBSCRIBE 与销毁

- `UnsubscribeProcessor`：`session.removeSubscription(filter)` + `topicRegistry.removeSubscribeTopic(...)` + 集群反订阅。
- `DefaultSessionManager.destroyInternal`：用 `session.subscriptionFilters()` 生成集群反订阅列表，`topicRegistry.clear(session)` 后清空索引。
- 断连/接管不改订阅索引（持久会话保留；非持久会话 destroy 清理）。

## 4. 保留消息与 Retain Handling

在 SUBSCRIBE 结果应用后，对每个成功授予的订阅：

| Retain Handling | 行为 |
| --- | --- |
| 0 | 总是下发匹配的保留消息 |
| 1 | 仅当该 filter 在本次 SUBSCRIBE 前不存在时下发 |
| 2 | 不下发 |

合并规则（同一 SUBSCRIBE 报文内）：

- 按保留主题去重：同一 topic 被多个 filter 命中只下发一条。
- QoS = `min(该 topic 所有命中订阅授予 QoS 的最大值, 保留消息 QoS)`。
- RETAIN 强制为 `1`（保留消息下发语义，不受 RAP 影响）。
- Subscription Identifier 取命中订阅的非空 ID 并集。
- No Local 不适用于保留消息下发（保留消息不是当前客户端刚发布的消息）。
- 保留消息下发走 `session.sendPublish`，遵守出站配额与包大小检查。

## 5. 统一扇出合并（`SubscriptionDelivery`）

位置：`jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SubscriptionDelivery.java`（包内可见策略类）。

### 5.1 输入与输出

```java
record Delivery(
        MqttSession session,
        MqttQoS qos,
        boolean retain,
        int packetId,                 // 在线 QoS>0 时由 plan 分配；离线或 QoS0 为 0
        MqttProperties extraProperties, // 仅 broker 构造的订阅标识属性；可能为 NO_PROPERTIES
        Set<Integer> identifiers) {   // 合并后的订阅标识集合（不可修改）
}

static List<Delivery> plan(Set<SubscribeTopic> matches,
                           String publisherClientId,
                           MqttQoS publishQos,
                           boolean publishRetain);
```

`Delivery` 不携带源消息属性；源属性复制与清理由 `MessageUtils.wrapPublishMessage` 负责（见 §5.2 第 4 步），避免 plan 与包装阶段重复追加。

### 5.2 算法

1. 按 `session` 分组；对每个 `SubscribeTopic` 从 `session.getSubscription(filter)` 取 `Subscription`；取不到视为陈旧索引并跳过。
2. No Local：`publisherClientId != null && publisherClientId.equals(session.getClientId()) && subscription.noLocal` → 跳过。
3. 剩余订阅：
   - `maxGranted = max(subscription.grantedQos)`；
   - `deliveryQos = min(publishQos, maxGranted)`；
   - `retain = any(subscription.retainAsPublished) ? publishRetain : false`；
   - `identifiers = LinkedHashSet` 收集非空 `subscriptionIdentifier`。
4. `plan` 生成每会话合并结果与标识集合；`MessageUtils.wrapPublishMessage` 负责复制源属性、剥离 `SUBSCRIPTION_IDENTIFIER`/`TOPIC_ALIAS` 并追加 broker 构造的标识属性。v3 会话输出 `NO_PROPERTIES`。
5. 生成 packetId：QoS0 或离线会话 = 0；在线 QoS>0 调用 `session.generateMessageId()`，失败（-1）则跳过该会话并告警。
6. 调用方决定在线发送或离线入队。

### 5.3 接入点

- `PublishProcessor` QoS0/QoS1 扇出（含定向投递 `send(clientId, ...)`，先按目标 clientId 过滤匹配集再走 plan）。
- `CommonProcessor` PUBREL 的 QoS2 扇出：`pmsg` 为缓存源消息，plan 后逐 Delivery 发送；`pmsg` 释放纪律不变。
- `DefaultSessionManager.publishWill`：发布者 clientId = will 所属会话 clientId；`publishRetain = will.isRetain()`；RAP 任一规则生效；No Local 可抑制自遗愿。离线订阅者保持现有“不下发 Will”的行为。
- 离线会话（普通 PUBLISH）：每会话只保存一条合并后的 `SessionMessage`（packetId 0）；Subscription Identifier 随 `SessionMessage` 在内存中保留并随离线回放下发，跨进程重启不持久化（见 §13）。

### 5.4 消息构建

- 新增 `MessageUtils.wrapPublishMessage(message, qos, packetId, protocolVersion, retain, extraProperties)` 重载：
  - v5 使用源 Properties 副本并追加 extra；v3 用 `NO_PROPERTIES`；
  - RETAIN 由参数控制；
  - payload 仍 `copy()`，所有权与原实现一致。
- 旧 4 参数重载保留并委托（retain=false、无 extra）。

## 6. CONNACK 与兼容性

- `ServerCapabilities` 新增 `wildcardSubscriptionAvailable`、`subscriptionIdentifierAvailable`，默认均为 `true`。
  - 为减少既有 7 参数构造调用改动，保留 7 参数便捷构造器委托到 9 参数 canonical 构造器（两者为 true）。
  - `toConnackProperties()` 新增 `WILDCARD_SUBSCRIPTION_AVAILABLE=1`、`SUBSCRIPTION_IDENTIFIER_AVAILABLE=1`。
- v3：CONNACK 不输出属性；订阅选项取默认值；无 Subscription Identifier；重叠订阅合并同样生效（行为变化：不再重复下发，MQTT 3.1.1 允许）。
- 保留现有 `MqttSession.write` / `sendPublish` 所有权与流控契约；PUBLISH 构建统一走新的重载。

## 7. 错误处理

| 场景 | v5 | v3 |
| --- | --- | --- |
| SUBSCRIBE 中 Subscription Identifier 为 0 | DISCONNECT 0x82 + 关闭 | 不适用 |
| SUBSCRIBE 中多个 Subscription Identifier | DISCONNECT 0x82 + 关闭 | 不适用 |
| Subscription Identifier > 268435455 | DISCONNECT 0x82 + 关闭 | 不适用 |
| 订阅选项保留位非法 | 由 Netty 解码器按畸形包处理（DISCONNECT 0x81） | 不适用 |
| ACL 拒绝 | SUBACK 0x87 | SUBACK 0x80 |
| 超出 `maxTopicSubscriptions` | SUBACK 拒绝码（现有行为） | 同左 |

- 指标：`subscription_identifier_invalid`；日志带 clientId/filter/messageId。
- 服务端主动 DISCONNECT 沿用 `closeWithDisconnect`（先写后关）。

## 8. 并发与一致性

- 默认内联 ACL 下，SUBSCRIBE/UNSUBSCRIBE 的 apply 在同一连接的控制通道串行执行。`AclExecutor.requiresOffload()==true` 时 ACL 回调经 `scheduleOnControl` 重新入队，同一连接报文之间的 apply 顺序不作为契约，需依赖 generation 栅栏与回滚（见 §13）。会话索引使用 `ConcurrentHashMap`，fan-out 读无锁。
- 重订阅直接覆盖写入 registry，不再先移除旧项，避免并发 PUBLISH 在移除与重加之间漏投；registry 中该 filter 的 QoS 可能保留旧值（`SubscribeTopic.equals` 仅含 filter+session），fan-out 以会话索引授予 QoS 为准，忽略匹配项 QoS。fan-out 若在索引与 registry 两次写入之间读到旧 registry 项，会因索引已更新为新订阅而使用新选项（filter 相同，语义可接受）。
- registry 与索引可能短暂不一致（陈旧项/缺失项）：fan-out 以会话索引为准，取不到订阅即跳过；注销时两处都清理。
- 会话被接管时订阅属于会话，不随连接清理；destroy 统一清理索引与 registry。

## 9. 性能

- 合并按 `Set<SubscribeTopic>` 分组，典型订阅数下 O(matches)。
- 每会话最多一条 PUBLISH，重叠订阅场景减少复制与网络开销。
- 当前每会话分配一个小集合收集标识符；无标识符时构造出的属性为 `NO_PROPERTIES`，不产生额外网络属性。
- 基准验收：`MqttLoadBenchmarkTest` ≥ Phase C 前基线 90%。

## 10. 测试与验收

### 10.1 单元测试

- `SubscriptionTest` / `SubscribeProcessorTest`：v5 选项解析、v3 默认值、标识符唯一性与边界、0x82 分支、重订阅替换与配额、SUBACK 授予、回滚不得覆盖更新的订阅。
- `SubscribeRetainHandlingTest`：RH 0/1/2；同报文重叠 filter 的保留消息去重、QoS/ID 合并、RETAIN=1。
- `SubscriptionDeliveryTest`：No Local 过滤、max QoS、RAP 任一、ID 并集、陈旧索引跳过、v3 无属性、在线 QoS>0 packetId 耗尽跳过、`wrapPublishMessage` 与 plan 组合不重复/不泄漏客户端标识。
- `RetainMessageTest`：属性头为 null 时保留消息构建不抛异常。
- `DefaultSessionManagerTest`：Will 路径复用重叠订阅合并（单条 PUBLISH、QoS、RETAIN 与标识集合）。
- `MqttSession` 索引单测：put/remove/count/filters。
- 既有 `ServerCapabilitiesTest` 覆盖 CONNACK 新属性；其余由上述网络用例覆盖。

### 10.2 网络测试（`jmqx.network.tests`）

新增 `Mqtt5SubscriptionOptionsTest`（共 12 条用例）：
- 重叠订阅 `a/#` QoS0 + `a/b` QoS1，携带不同 ID：只收到一条 QoS1，包含两个 Subscription Identifier。
- No Local=1：客户端收不到自己发布的消息，另一客户端正常收到。
- RAP=1 与 RAP=0 对 RETAIN 标志的影响（保留发布 + 在线扇出）。
- RH=0 每次重订阅都收保留消息；RH=1 首次收、重订阅不收；RH=2 从不收。
- Subscription Identifier 出现在下发 PUBLISH 中；CONNACK Wildcard/Subscription Identifier Available=1。
- v3：无新属性，重叠订阅合并后只收一条。
- 离线重连：合并后每会话一条；离线队列在内存中保留 Subscription Identifier，网络测试断言重连回放消息携带 `{1,2}`。
- 非法 Subscription Identifier（0）触发 DISCONNECT `0x82`。
- 重订阅同一 filter 不带标识符时清除旧标识符，后续 PUBLISH 不再携带。
- 单个 SUBSCRIBE 报文内重复 filter 按最后一条选项生效，只下发一条。

### 10.3 回归与验收

- `mvn -pl jmqx-broker test`、`-Djmqx.network.tests=true`、`-Djmqx.integration.tests=true` 全绿；
- client 单元/IT 全绿；
- `MqttLoadBenchmarkTest` ≥ Phase C 前基线 90%（2026-12-05）：
  - 参数：`subs=10`、`pubs=1`、`messages=5000`、`payload=32B`、`port=18830`；
  - 方式：先在基线 `f0364ef` 临时 worktree 跑 3 次，再在 HEAD `322453b` 跑 3 次，取中位数；
  - 环境：`Darwin 27.2.0 arm64`、OpenJDK `17.0.17` LTS、Apple M1 Max；
  - 原始值：基线 3130/4879/5081（中位数 4879 msg/s），HEAD 5282/4550/3648（中位数 4550 msg/s）；
  - 结论：ratio 93.26%（≥90%，不回退）；最好值 5282/5081 = 103.96%，均值比约 103.0%；单轮方差较大，按约定中位数口径判定；
- 验收清单：
  - [x] No Local / RAP / Retain Handling 有测试闭环；
  - [x] Subscription Identifier 有测试闭环；
  - [x] 重叠订阅合并语义有测试闭环；
  - [x] CONNACK Wildcard / Subscription Identifier Available 正确；
  - [x] v3 兼容性测试通过。

### 10.4 回归执行记录（2026-12-05）

加固后复跑（含 4 个新增单元用例与 3 个新增网络用例）：

| 命令 | Tests run | Failures | Errors | Skipped | 结果 |
| --- | --- | --- | --- | --- | --- |
| `mvn -pl jmqx-broker test` | 302 | 0 | 0 | 59 | SUCCESS |
| `mvn -pl jmqx-broker -Dtest=Mqtt5SubscriptionOptionsTest -Djmqx.network.tests=true test` | 12 | 0 | 0 | 0 | SUCCESS |
| `mvn -pl jmqx-broker -Djmqx.network.tests=true test` | 302 | 0 | 0 | 7 | SUCCESS（复跑） |

`Mqtt5SubscriptionOptionsTest` 共 12 个用例，加固后 12/12 通过。

加固后集成复跑（2026-12-05）：

| 命令 | Tests run | Failures | Errors | Skipped | 结果 |
| --- | --- | --- | --- | --- | --- |
| `mvn -pl jmqx-broker -Djmqx.integration.tests=true test` | 302 | 0 | 0 | 53 | SUCCESS；BootstrapTest 4、MassiveConnectionTest 1、BrokerStressTest 1 通过 |

client 侧记录（加固未修改 client，沿用当日加固前结果）：

| 命令 | Tests run | Failures | Errors | Skipped | 结果 |
| --- | --- | --- | --- | --- | --- |
| `mvn -pl jmqx-client -am -Djmqx.integration.tests=true test` | broker 295（50 skipped）+ client 41（单元测试；client IT 单独见下） | 0 | 0 | 50 + 0 | SUCCESS |
| `mvn -pl jmqx-client -Dtest='*IT' test` | 39 | 0 | 0 | 4 | SUCCESS；Mqtt3/5 ClientIT 与 TransportIT 共 35 个通过，Mqtt3/5 ThirdPartyIT 4 个跳过 |

网络套件首跑 `Mqtt5SubscriptionOptionsTest.retainHandlingControlsRetainedDelivery` 出现 1 个 `ChannelBindException`（`randomPort()` 端口探测与绑定之间的 TOCTOU 竞争）；单独复跑该类、全量复跑均全绿。属既有测试模式的环境性竞争，非本阶段产品缺陷，未改代码。

## 11. 文件影响（预估）

- 新增：`Subscription`、`SubscriptionDelivery`、对应测试。
- 修改：`MqttSession`、`SubscribeProcessor`、`UnsubscribeProcessor`、`PublishProcessor`、`CommonProcessor`、`DefaultSessionManager`、`ServerCapabilities`、`MessageUtils`、`SubscribeTopic`（可选清理）、`jmqx-broker/README.md`。
- 不修改：`jmqx-client`、集群协议、公开 SPI。

## 12. 实现拆分建议

1. **C1 订阅状态与选项解析**：`Subscription`、`MqttSession` 索引、SUBSCRIBE 解析/校验/替换、UNSUBSCRIBE、CONNACK 能力位。
2. **C2 保留消息与 RH**：RH 三态、保留消息合并去重。
3. **C3 扇出合并**：`SubscriptionDelivery`、PUBLISH/PUBREL/Will/定向投递接入、离线合并。
4. **C4 网络闭环与回归**：网络测试、v3 兼容、基准与文档。

## 13. 已知残余（实现前声明）

- `SessionMessage` 在内存中保留标识符并随离线回放下发；跨进程重启不持久化，待 Phase D 完整属性持久化解决。
- 集群转发的消息没有本地发布者 clientId；No Local 对这类消息不抑制（与“消息不是该客户端直接发布”一致）。
- 重叠订阅合并后，若标识符并集导致 PUBLISH 超过客户端 Maximum Packet Size，按 Phase B 出站规则丢弃并记 `outbound_packet_too_large`（不截断标识符）。
- 同一客户端分多个 SUBSCRIBE 报文订阅重叠 filter 时，保留消息按每次订阅分别下发；只有同一报文内的保留消息去重。
- Subscription Identifier Available / Wildcard Available 固定宣告为 1，不提供关闭配置。
- 异步 ACL（`requiresOffload()==true`）下同一连接的 SUBSCRIBE/UNSUBSCRIBE apply 顺序不保证；generation 栅栏只保证 takeover/destroy 后的过期结果不生效，不保证同连接 last-SUBSCRIBE-wins，客户端不应依赖该顺序。默认内联 ACL 不受影响。
- 网络测试的“只下发一条”负向断言依赖 300ms 观察窗，属测试限制；正向 QoS/标识断言是主证据，且重传周期 5s 大于该窗口。
- 空 SUBSCRIBE 载荷与空 topic filter 未显式拒绝（既有边界，Phase B/C 未引入）。
- 窄竞态：destroy 与旧 apply 回滚在两次栅栏之间交错时，可能残留死会话的 registry/索引条目；`plan` 会跳过 DESTROYED 会话，不会产生错误投递，属缓慢资源泄漏，窗口极窄，记录为后续加固项。
