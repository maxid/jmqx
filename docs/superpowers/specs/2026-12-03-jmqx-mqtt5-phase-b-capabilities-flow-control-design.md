# jmqx MQTT v5 Phase B：能力协商与流控设计

- **日期**: 2026-12-03
- **状态**: 已定稿，待实现
- **范围**: `jmqx-broker`；`jmqx-client` 不在本阶段
- **前置**: Phase A 会话生命周期与遗留加固已完成（`0a37c90..d307482`）
- **路线图**: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md` §2

## 1. 目标与非目标

### 1.1 目标

1. CONNACK 能力集：Maximum QoS、Maximum Packet Size、Receive Maximum、Topic Alias Maximum、Server Keep Alive，保留现有 Retain Available / Shared Subscription Available。
2. 双向 Receive Maximum：入站超限拒绝，出站按客户端配额排队并在 ACK 后排空。
3. 双向 Topic Alias：入站解析、出站自动分配，LRU 淘汰，QoS1/2 重试期间固定别名。
4. Maximum Packet Size：服务端入站解码上限与客户端出站上限，超限按协议拒绝。
5. Maximum QoS：入站校验、SUBACK 降级、出站收敛。
6. Server Keep Alive：配置覆盖并写入 CONNACK，空闲检测使用覆盖值。
7. v3 客户端行为不变；不修改公开 SPI。

### 1.2 非目标

- QoS1/QoS2 已发出未确认消息跨重连重发（沿用 Phase A 限制）。
- Topic Alias 跨连接持久化。
- 订阅选项、Subscription Identifier、共享订阅、Reason String/User Property 持久化、增强认证（C/D/E/F）。
- jmqx-client 的 v5 能力协商 API。

## 2. 架构与状态模型

```text
CONNECT ─► ConnectProcessor ─► ServerCapabilities(config) ─► CONNACK properties
                │
                ▼
        MqttConnection（连接级）
          ├─ clientMaximumPacketSize / clientReceiveMaximum / clientTopicAliasMaximum
          ├─ inboundInflight（入站 Receive Maximum）
          ├─ inboundTopicAliases（入站 alias → topic）
          ├─ outboundTopicAliases（topic ↔ alias、LRU、pin）
          └─ outboundAliasByPacketId（QoS1/2 重试期间固定 alias）
                │
        MqttSession（会话级）
          ├─ outboundInflight（等待 PUBACK/PUBCOMP）
          ├─ outboundPending（配额用尽时的待发 SessionMessage 队列）
          └─ detach 时持久会话把 pending 转入 MessageRegistry 离线队列
```

职责边界：

- `MqttConnection`：连接级协商结果、双向别名、入站配额、出站 PUBLISH 的别名改写与包大小检查。
- `MqttSession`：出站配额门控、待发队列、ACK 释放与排空、断连转离线队列。
- 处理器只做编排，不直接维护流控计数。
- `MqttConfiguration` 是服务端能力的唯一来源；`ServerCapabilities` 每次 CONNECT 从配置派生。

## 3. 配置与 ServerCapabilities

### 3.1 新增配置字段（`MqttConfiguration`）

| 字段 | 默认值 | 边界与说明 |
| --- | --- | --- |
| `receiveMaximum` | 65535 | 1..65535；0 视为配置错误，启动时归一化为 65535 并告警 |
| `maximumQos` | 2 | 0/1/2；越界归一化为 2 |
| `topicAliasMaximum` | 16 | 0..65535；服务端入站与出站分配上限 |
| `serverKeepAliveSeconds` | null | null=不覆盖；0=禁用 keepalive；>0=覆盖值 |
| `maxPendingMessages` | 10000 | 会话待发队列上限；0=不限 |

`maximumPacketSize` 复用现有 `messageMaxSize`（默认 4MB），不新增重复字段。所有字段带标准 getter/setter，保持向后兼容。

### 3.2 `ServerCapabilities`（新增）

位置：`jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ServerCapabilities.java`

```java
public record ServerCapabilities(
        int maximumPacketSize,
        int receiveMaximum,
        int maximumQos,
        int topicAliasMaximum,
        Long serverKeepAliveSeconds,
        boolean retainAvailable,
        boolean sharedSubscriptionAvailable) {

    public static ServerCapabilities from(MqttConfiguration config);
    public MqttProperties toConnackProperties(); // 不含 Assigned Client Identifier / Session Expiry
}
```

- `from` 负责边界归一化。
- `toConnackProperties` 输出：Maximum Packet Size、Receive Maximum、Topic Alias Maximum、Retain Available、Shared Subscription Available；Maximum QoS 仅在 `maximumQos < 2` 时输出（MQTT 5 要求该属性只能为 0/1，值为 2 表示不限制且必须省略）；`serverKeepAliveSeconds != null` 时追加 Server Keep Alive。
- `MqttMessageBuilder.connectAckMessage` 新增接收 `ServerCapabilities` 的重载；旧重载保留并用默认能力委托。

## 4. CONNECT / CONNACK 流程

### 4.1 客户端属性解析（仅 v5）

在 `ConnectProcessor.process` 入口、版本校验之后解析：

| CONNECT 属性 | 存储 | 校验 |
| --- | --- | --- |
| Maximum Packet Size | `source.clientMaximumPacketSize` | 0 → CONNACK 0x82 |
| Receive Maximum | `source.clientReceiveMaximum` | 0 → CONNACK 0x82 |
| Topic Alias Maximum | `source.clientTopicAliasMaximum` | 0..65535 |
| Server Keep Alive | 不读取客户端值 | 服务端配置覆盖 |

- 出站别名上限：`source.outboundTopicAliasLimit = min(clientTopicAliasMaximum, config.topicAliasMaximum)`。
- 入站别名上限：`source.inboundTopicAliasLimit = config.topicAliasMaximum`。
- 入站 Receive Maximum：`source.inboundReceiveMaximum = config.receiveMaximum`。
- 无效属性在鉴权前拒绝，避免建立会话；v5 返回 CONNACK 0x82，v3 不涉及。

### 4.2 Keep Alive

- 有效值：`serverKeepAliveSeconds != null ? serverKeepAliveSeconds : header.keepAliveTimeSeconds()`。
- `ConnectRequest.keepalive` 传入有效值；`doAfterAuthenticated` 的 `onReadIdle` 使用有效值 × 2。
- 有效值为 0 时不注册 idle 超时。
- CONNACK 仅当配置覆盖时携带 Server Keep Alive。

### 4.3 CONNACK 能力集

- 成功路径由 `ServerCapabilities.toConnackProperties()` 生成能力属性，再合并 Assigned Client Identifier / Session Expiry 覆盖现有逻辑。
- 若成功路径 CONNACK 编码后超过客户端声明的 Maximum Packet Size，关闭连接并告警（不再发送）；客户端未声明上限（0）或 v3 不检查。
- 拒绝路径只带必要属性，不宣告能力集；拒绝 CONNACK 固定为最小报文，不做 Maximum Packet Size 检查（设计约定）。
- v3 不输出任何 v5 属性。

## 5. 入站流控与校验

### 5.1 解码失败（Maximum Packet Size）

`MqttReceiveContext.apply` 不再简单过滤 `decoderResult` 失败报文：

- `TooLongFrameException` → v5 连接发 DISCONNECT 0x95 后关闭；v3/版本未知直接关闭。
- 其他解码失败 → v5 发 DISCONNECT 0x81 后关闭；v3 关闭。
- 连接版本从 `connection.currentSession().getProtocolVersion()` 读取；尚未完成 CONNECT 时为 0，按 v3 处理。
- 上报 `recordDroppedMessage("packet_too_large" / "malformed_packet")`。

### 5.2 PUBLISH 入口顺序（`PublishProcessor.process`）

对来自真实连接的 v5 PUBLISH，按以下顺序处理；任一步失败即协议错误并终止：

1. **Topic Alias 解析**（§7.1）。
2. **Maximum QoS 校验**：QoS > `config.maximumQos` → DISCONNECT 0x9B（v3 关闭）。
3. **入站 Receive Maximum**：
   - QoS1/2 先取配额；QoS2 重复包（`qos2MsgCache` 已有同 packetId）不重复取配额；
   - 取配额失败 → DISCONNECT 0x93（v3 关闭）。
4. ACL 与扇出（现有逻辑）。
5. 发送 ACK 并释放配额：
   - QoS1：PUBACK 发出后释放；
   - QoS2：正常路径在 PUBCOMP 发出后释放；PUBREC reason ≥0x80 时在 PUBREC 后立即释放；
   - ACL 拒绝同样走对应 ACK 并释放；
   - QoS2 `cacheQos2Msg` 因 `maxInflightQos2` 拒绝时释放配额；v5 回 PUBREC `0x97`（Quota exceeded），v3 直接丢弃并记录指标。

`MqttConnection` 提供：

```java
boolean tryAcquireInbound(int maximum);
void releaseInbound();
```

实现为 `AtomicInteger` CAS，保证不超过上限；连接关闭时计数随连接丢弃。

### 5.3 集群/内部消息

`wrapper.getConnection() == null` 或 `session.getIsCluster()` 的内部消息跳过别名、QoS 上限、入站配额检查，沿用现有集群分发语义。

## 6. 出站流控与待发队列

### 6.1 配额模型

- 客户端 Receive Maximum 决定每个连接允许的并发 QoS1/2 PUBLISH。
- `MqttSession` 维护：
  - `outboundInflight`：已提交、等待 PUBACK/PUBCOMP 的数量；
  - `outboundPending`：配额用尽或提交失败时的待发队列（FIFO，`SessionMessage`）；
  - `outboundPendingCount` 与上限 `config.maxPendingMessages`。
- `MqttSession` 新增统一入口：

```java
PublishResult sendPublish(MqttPublishMessage message);       // 扇出/Will/离线回放/retained
void onOutboundAck(int packetId);                            // PUBACK / PUBCOMP / 失败 PUBREC
List<SessionMessage> drainPendingForDetach();                // detach 转离线队列
void clearOutbound();                                        // destroy
```

- `ConnectProcessor.sendOfflineMessage` 改为经 `session.sendPublish` 发送；`SUBMITTED` 继续、`NOT_SENT`/`NOT_OWNER` 按现有尾部回填逻辑交给 `SessionManager.requeue`、`TOO_LARGE` 跳过并继续。

### 6.2 发送判定

对 QoS0：

- 直接调用 `connection.sendPublish`；失败即丢弃（与现有 QoS0 语义一致），返回 `NOT_OWNER`，不占配额、不排队。

对 QoS1/2：

1. 若 `outboundPending` 非空 → 新消息直接入队，保证 FIFO。
2. 否则尝试占用配额（`outboundInflight < clientReceiveMaximum`）。
3. 配额可用 → 调用 `connection.sendPublish`：
   - `SUBMITTED`：保持配额，等待 ACK；
   - `NOT_SENT`：归还配额，消息转 `SessionMessage` 入队，触发延迟排空；
   - `TOO_LARGE`：归还配额，丢弃并记指标（永远无法发送）；
   - `NOT_OWNER`：归还配额；扇出场景直接丢弃，离线回放场景由调用方按现有尾部回填逻辑处理。
4. 配额不可用 → 消息转 `SessionMessage` 入队；队列满（`maxPendingMessages`）时丢弃新消息并记 `outbound_pending_full`。

### 6.3 `MqttConnection.sendPublish`

PUBLISH 出站统一入口，返回：

```java
public enum PublishResult {
    SUBMITTED,   // 已提交；QoS>0 已注册重试并固定别名
    NOT_SENT,    // 未提交且调用方仍持有消息所有权（可入队）
    TOO_LARGE,   // 超过客户端 Maximum Packet Size，已释放
    NOT_OWNER    // 已失去连接/会话绑定或 QoS0 提交失败，已释放
}
```

处理顺序：

1. 校验 `superseded` 与双向绑定，失败 → 释放并返回 `NOT_OWNER`。
2. 应用出站 Topic Alias（§7.2），得到待发送消息；保留原始完整 topic 用于 `NOT_SENT` 时回退。
3. 客户端设置了 Maximum Packet Size 时，计算编码后大小；超限 → 释放并返回 `TOO_LARGE`。
4. QoS>0：注册重试（重试副本使用别名改写后的消息），固定 alias 并记录 `packetId → alias`；提交首包。
5. 提交失败：
   - QoS>0：取消本次重试、解除 alias 固定，恢复原始消息所有权，返回 `NOT_SENT`；
   - QoS0：释放消息，返回 `NOT_OWNER`。
6. 提交成功 → `SUBMITTED`。

`sendPublish` 的 `NOT_SENT` 契约要求消息仍是完整 topic 的可发送状态，调用方才能安全转 `SessionMessage`。别名改写产生的临时消息在 `NOT_SENT` 时释放，原消息保留。

### 6.4 ACK 与排空

- PUBACK（`PublishAckProcessor`）：释放出站配额 1，解除对应 alias 固定，触发排空。
- PUBREC：
  - reason ≥0x80：释放配额 1，解除 alias 固定，触发排空；
  - 成功：不释放（等待 PUBCOMP）。
- PUBCOMP（`CommonProcessor`）：释放配额 1，解除 alias 固定，触发排空。
- ACK 处理使用 `wrapper.getConnection()` 作为来源连接；别名解除只作用于该连接，连接已失配时跳过；配额释放作用于会话并做 0 下溢保护，避免 takeover 后旧连接的迟到 ACK 影响新连接。
- 排空在 `MqttSession` 的 `outboundLock` 内按 FIFO 进行；每次取队首，构造 PUBLISH 并**直接调用 `connection.sendPublish`**（不再经过会话入口，避免重入队列）。`SUBMITTED` 继续；`NOT_SENT` 放回队首并停止；`NOT_OWNER` 放回队首并停止（等待 detach 转离线队列）；`TOO_LARGE` 丢弃并继续。
- 排空触发点：上述 ACK、重连 attach、`NOT_SENT` 后的延迟重试（复用 `TimeAckManager` 或 publish scheduler 的一次性任务）。
- 计数下溢保护：`outboundInflight` 减到 0 为止，并记录指标。

### 6.5 断连、接管与销毁

- `detach`：
  - 持久会话：`drainPendingForDetach()` 按序交给 `MessageRegistry.saveSessionMessage`（复用 `SessionManager.requeue` 的锁内身份复核）；
  - 非持久会话：清空；
  - `outboundInflight` 归零（已发出未确认不重发，沿用 Phase A 限制）。
- `takeover`：pending 保留在会话对象上；新连接 attach 后由 `ok()` 触发排空；inflight 归零。
- `destroy`：清空 pending 与 inflight。
- 连接级 alias、入站配额随 `MqttConnection` 丢弃。

## 7. Topic Alias

### 7.1 入站

在 PUBLISH 进入 ACL 前解析 `TOPIC_ALIAS`：

| 输入 | 行为 |
| --- | --- |
| 无 alias，topic 非空 | 正常处理 |
| 无 alias，topic 为空 | DISCONNECT 0x82 |
| alias=0 或 > 服务端 `topicAliasMaximum` | DISCONNECT 0x94 |
| alias 合法，topic 非空 | 建立/更新 `inboundTopicAliases[alias]=topic` |
| alias 合法，topic 为空且已映射 | 用映射 topic 重写消息 |
| alias 合法，topic 为空且未映射 | DISCONNECT 0x82 |

- 重写后的 PUBLISH 使用真实 topic，移除 `TOPIC_ALIAS` 属性；payload/properties 其余部分保留。
- 引用所有权：原始 PUBLISH 由入站框架（Reactor Netty `FluxReceive`，`MqttPublishMessage` 是 `ByteBufHolder`）在 `onNext` 返回后释放；重写消息通过 `duplicate()` 与原消息共享引用计数（不新增引用），dispatch 时由 `MessageProxy.HeadIntercept` 同步 `retain()` 保证跨线程存活，随后由 dispatcher 释放该 `retain`。处理器不得释放原始报文，否则会与框架的释放叠加导致共享缓冲区提前失效。
- 别名表为每连接 `ConcurrentHashMap`，连接关闭即丢弃。
- v3 报文带 v5 属性按畸形包处理（现有解码器行为）。

### 7.2 出站

每连接维护：

- `topic → alias`、`alias → TopicAliasEntry(topic, pinCount)`；
- LRU：`LinkedHashMap` accessOrder，容量 = `min(客户端 Topic Alias Maximum, config.topicAliasMaximum)`；
- `packetId → alias`：QoS1/2 消息从提交到 ACK 期间固定映射。

发送 PUBLISH 时：

1. 目标为 v3 或上限为 0 → 原样发送完整 topic。
2. 已有映射 → 空 topic + alias 属性。
3. 未映射且有空位 → 分配下一个 alias（1..上限），完整 topic + alias 属性。
4. 表满 → 淘汰未 pin 的 LRU；全部 pin 则本次不带别名，发送完整 topic。
5. QoS>0 且使用别名 → pin +1，记录 `packetId → alias`；ACK/失败/重试耗尽时 pin −1。

- 重试副本携带相同的空 topic + alias；alias 在 ACK 前保持 pin，不会被重新映射。
- 别名改写统一在 `MqttConnection.sendPublish` 内完成，覆盖 fan-out、Will、离线回放、retained。
- 出站大小检查在别名改写之后执行。

## 8. Maximum QoS

- 入站 PUBLISH QoS > `maximumQos` → DISCONNECT 0x9B；v3 关闭。
- SUBSCRIBE：SUBACK 授予 `min(请求 QoS, maximumQos)`，`SubscribeTopic` 保存授予值。
- 出站 fan-out / Will / 离线回放 / retained 的下发 QoS 统一为
  `min(发布 QoS, 授予 QoS, maximumQos)`。
- 服务端 `maximumQos < 2` 时不广告 QoS2；现有 QoS2 缓存/重试路径保留但不会被新会话使用。

## 9. 错误处理

| 场景 | v5 | v3 |
| --- | --- | --- |
| 入站 Receive Maximum 超限 | DISCONNECT 0x93 + 关闭 | 关闭 |
| Topic Alias 越界/为 0 | DISCONNECT 0x94 + 关闭 | 关闭 |
| 空 topic + 未映射 alias | DISCONNECT 0x82 + 关闭 | 关闭 |
| 入站报文超过 Maximum Packet Size | DISCONNECT 0x95 + 关闭 | 关闭 |
| PUBLISH QoS > Maximum QoS | DISCONNECT 0x9B + 关闭 | 关闭 |
| 畸形属性/报文 | DISCONNECT 0x81 + 关闭 | 关闭 |
| CONNECT 属性非法（Receive Maximum=0 等） | CONNACK 0x82 拒绝 | 不适用 |

- 服务端主动 DISCONNECT 使用 `writeAndClose`：先写后 flush，再关闭；写失败也关闭。
- 服务端错误 DISCONNECT 不抑制 Will；`detach` 仍按 NETWORK_CLOSED 处理。
- 指标：`recordDroppedMessage` 使用 `receive_maximum_exceeded`、`topic_alias_invalid`、`packet_too_large`、`qos_not_supported`、`protocol_error`、`outbound_pending_full`、`outbound_packet_too_large`；日志带 clientId/topic/packetId。

## 10. 兼容性与风险

### 10.1 兼容性

- v3 客户端：无新属性、无别名、Receive Maximum 65535、Keep Alive 使用客户端值。
- 现有 `MqttSession.write(MqttMessage, boolean)` 保留；PUBLISH 路径内部转 `sendPublish`，控制报文仍走 `write`。
- `MqttMessageBuilder.connectAckMessage` 旧重载保留，默认能力与当前一致（Retain Available=1、Shared Subscription Available=0）。
- 不修改 `AuthManager` / `AclManager` / `PlatformDispatcher` / `MetricsManager` 公开 SPI。

### 10.2 风险与缓解

| 风险 | 缓解 |
| --- | --- |
| 配额计数下溢/泄漏 | `AtomicInteger` CAS + 归零保护；ACK 路径单测覆盖 QoS1/QoS2/失败 PUBREC |
| alias 在重试期间被重映射 | pin 计数，ACK 前禁止淘汰 |
| 待发队列 OOM | `maxPendingMessages` 上限，超出丢新并记指标 |
| 包大小计算与 Netty 编码不一致 | 专用 `MqttPacketSize` 覆盖本仓库出站属性类型；单测与真实编码字节数对拍 |
| 解码失败无法回 DISCONNECT | `MqttReceiveContext` 识别 `TooLongFrameException`；CONNECT 未完成时按 v3 关闭 |
| 出站配额排空阻塞线程 | 排空只做非阻塞 submit；发送失败放回队首并停止 |
| QoS2 重复包重复计数 | `qos2MsgCache` 判重后再取配额 |
| 能力属性影响旧客户端 | 仅 v5 输出；v3 路径单测锁定 |

## 11. 测试与验收

### 11.1 单元测试

- `ServerCapabilitiesTest`：默认值、边界归一化、CONNACK 属性、v3 不输出。
- `ConnectProcessorTest`：客户端属性解析、非法值拒绝、Keep Alive 覆盖。
- `MqttConnectionFlowControlTest`：入站配额获取/释放/重复 QoS2；出站 `PublishResult` 四种结果；alias pin/unpin；包大小检查。
- `MqttSessionFlowControlTest`：FIFO 待发、配额排空、队列上限、断连转离线、takeover 保留 pending。
- `TopicAliasTest`：入站映射/未知/越界；出站分配/LRU/pin/重试稳定。
- `MqttPacketSizeTest`：与 Netty 实际编码字节数对拍（至少 PUBLISH 常见属性组合）。

### 11.2 网络测试（`jmqx.network.tests`）

新增 `Mqtt5CapabilityFlowControlTest`：

- CONNACK 能力集完整性与默认值；
- 客户端 Receive Maximum=1：服务端出站排队，客户端 PUBACK 后收到下一条；
- 入站 PUBLISH 超过 Receive Maximum → DISCONNECT 0x93；
- 入站 Topic Alias 越界/未知 → 0x94 / 0x82；合法别名正常路由；
- 出站 Topic Alias：订阅者收到空 topic + alias 的 PUBLISH，解析后主题正确；
- 入站超大 PUBLISH → DISCONNECT 0x95；
- QoS > Maximum QoS → DISCONNECT 0x9B；
- v3 客户端不收到新属性，行为不变。

### 11.3 回归与验收

- `mvn -pl jmqx-broker test` 全绿；
- 网络测试、client IT、Bootstrap IT 全绿；
- `MqttLoadBenchmarkTest` 同参数对比 Phase B 前/后，HEAD ≥ 90% 基线；
- 基准对比（2026-12-04）：baseline 8924055 median 6721 msg/s，Phase B HEAD median 6531 msg/s，比值 97.17%（要求 ≥90%）。
- 验收清单：
  - [x] CONNACK 能力集正确；
  - [x] 双向 Receive Maximum 有测试闭环；
  - [x] 双向 Topic Alias 有测试闭环；
  - [x] Maximum Packet Size / Maximum QoS 有测试闭环；
  - [x] Server Keep Alive 有测试闭环；
  - [x] v3 兼容性测试通过。

## 12. 实现拆分建议

1. **B1 能力协商**：`MqttConfiguration` 字段、`ServerCapabilities`、CONNECT 解析、CONNACK 属性、Server Keep Alive、Maximum QoS 上限与 SUBACK 降级。
2. **B2 Receive Maximum**：连接入站配额；会话出站配额、待发队列、ACK 释放/排空、断连转离线。
3. **B3 Topic Alias + Maximum Packet Size**：双向别名、pin/LRU、`MqttPacketSize`、解码失败处理、出站大小检查。
4. **B4 回归与验收**：网络测试、client IT、基准对比、文档同步。

每个子阶段独立可测、独立提交；B1 是 B2/B3 的状态基础。

## 13. 文件影响（预估）

- 修改：`MqttConfiguration`、`MqttMessageBuilder`、`ConnectProcessor`、`MqttConnection`、`MqttSession`、`MqttReceiveContext`、`PublishProcessor`、`PublishAckProcessor`、`CommonProcessor`、`SubscribeProcessor`、`DefaultSessionManager`、`MessageUtils`
- 新增：`ServerCapabilities`、`MqttPacketSize`、对应测试类
- 不修改：`jmqx-client`、集群协议、公开 SPI

## 14. 已知残余（实现前声明）

- 待发队列复用 `SessionMessage`，只能保留 user properties；Content Type、Response Topic、Correlation Data、Message Expiry 等完整属性持久化留待 Phase D。
- 离线队列积压超过 `maxPendingMessages` 时，超出部分保留在离线队列，需下一次 CONNECT 才能继续回放；消息不丢失。
- 已发出未确认的 QoS1/2 消息不跨重连重发，沿用 Phase A 限制。
- 出站别名 LRU 固定，不提供可插拔策略。
- `MqttPacketSize` 只覆盖本仓库出站属性类型；若自定义拦截器注入未知属性，无法确认大小时记录告警并丢弃该消息（不放行超限风险）。
- QoS1/2 重试副本在正常 ACK 后会保留到首次重试定时器触发（约一个重试周期，默认 5s）才由 cleaner 释放；这是既有 `AbstractAck` 生命周期，并非永久泄漏，后续单独优化。
- `detach` 窗口内（状态已置 OFFLINE、待发队列尚未转入离线队列）到达的扇出消息可能先于旧 pending 入离线队列，重连回放顺序为尽力而为；该窗口不丢消息（除既有 check-then-write 竞态外）。
