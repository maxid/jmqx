# jmqx MQTT v5 Phase D：诊断与属性持久化设计

- **状态**: 已实现并通过验收（2026-12-06）
- **日期**: 2026-12-05
- **范围**: jmqx-broker
- **依赖**: Phase A（会话生命周期）、Phase B（能力协商与流控）、Phase C（订阅选项与重叠订阅合并）
- **路线图**: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`

## 1. 目标与非目标

### 1.1 目标

1. **PUBLISH 属性全量保真**：在线扇出、离线队列、保留消息、QoS2 缓存与 Will 全链路保留 Payload Format、Content Type、Response Topic、Correlation Data、User Property；Subscription Identifier 在在线/离线投递时按匹配订阅生成，保留消息按规范剥离、Will 不适用。
2. **Message Expiry**：按接收时刻计算绝对过期时间，投递时回填剩余秒数；过期消息不再下发，保留消息惰性清理。
3. **Reason Code 完整化**：PUBACK/PUBREC 成功路径区分 `0x00` 与 `0x10`，UNSUBACK 按 filter 回 `0x00/0x11`，PUBCOMP 对未知 packetId 回 `0x92`，并补齐 Topic Name Invalid 等错误路径。
4. **诊断属性**：仅在错误/非成功路径附带 Reason String 与 broker 配置的 User Property；尊重 CONNECT `Request Problem Information=0`。
5. **Request/Response 基础能力**：Response Topic / Correlation Data 透传并持久化；按 `Request Response Information` 下发 CONNACK `Response Information`；校验 Response Topic 不含通配符。
6. **v3 兼容**：所有新增属性/原因码仅用于 MQTT 5 会话，v3 报文形态不变。

### 1.2 非目标

- 跨进程重启持久化（`MessageRegistry` 仍是内存实现；绝对过期时间只在本进程内有效）。
- Topic Alias 持久化（连接级属性，投递时重新分配）。
- 完整 RPC 语义（Broker 内部请求关联、超时、回复路由）。
- Payload Format Indicator=1 时的 UTF-8 内容级校验。
- 集群协议格式变更（复用 `HeapMqttMessage.properties` 与 `timestamp`）。

## 2. 设计决策

| 决策 | 结论 |
| --- | --- |
| Phase D 范围 | 全量 D 一次完成 |
| 属性持久化 | 显式字段值对象 `PublishProperties`，不持久化原始 Netty 属性列表 |
| Message Expiry | 绝对 deadline + 投递回填剩余值 + 保留消息惰性清理 |
| 诊断属性默认 | 仅错误/非成功路径携带，受 Problem Information 控制 |
| 成功 Reason Code | 严格语义：无匹配订阅 `0x10`，无订阅可退 `0x11` |
| Request/Response | 属性透传 + 可配置 CONNACK Response Information，不做 RPC |

## 3. 架构总览

```text
入站 PUBLISH
   │
   ├─ 解析 PublishProperties（含 expiryAt 绝对时间）
   ├─ Response Topic 校验 → 非法：v5 QoS1/2 回 0x90，QoS0 断开 0x82
   │
   ├─ QoS0/1 ──► SubscriptionDelivery.plan ──► 在线：wrap(remainingExpiry)
   │                                      └─► 离线：SessionMessage(properties)
   ├─ QoS2   ──► Qos2CacheEntry(message, expiryAt)
   │                 └─ PUBREL 扇出：wrap(remainingExpiry)
   └─ Retain ──► RetainMessage(properties)（expiryAt 已过期则不存）

出站 PUBLISH
   │
   └─ MessageUtils.wrapPublishMessage(source, qos, packetId, version,
          retain, extraProperties, expiryAt, now)
        ├─ 过滤 Topic Alias / 源 Subscription Identifier
        ├─ 复制可持久化属性
        ├─ 写入剩余 Publication Expiry Interval
        └─ 追加 broker 构造的 Subscription Identifier

控制包
   └─ ReasonProperties.build(connection, reasonCode, defaultReason, config)
        ├─ Request Problem Information=0 → 省略
        ├─ reasonStringEnabled → Reason String
        └─ serverUserProperties → User Property
```

## 4. 数据模型

### 4.1 `PublishProperties`

新增不可变值对象 `plus.jmqx.broker.mqtt.message.PublishProperties`：

```java
public final class PublishProperties {
    private final Integer payloadFormat;          // 0/1，null=未设置
    private final String contentType;             // null=未设置
    private final String responseTopic;           // null=未设置
    private final byte[] correlationData;         // null=未设置，防御性拷贝
    private final List<UserPropertyPair> userProperties; // 有序、允许重复 key
    private final Long expiryAtMillis;            // null=不过期
    private final List<Integer> subscriptionIdentifiers; // 仅会话级使用
}
```

`UserPropertyPair` 为 record：`record UserPropertyPair(String key, String value)`。

构造器对 `correlationData` 做防御性拷贝，对 `userProperties` 与 `subscriptionIdentifiers` 使用 `List.copyOf`，保证对象不可变。

构造与转换：

- `static PublishProperties fromPublish(MqttPublishMessage message, long receivedAtMillis)`
  - 读取 Payload Format、Content Type、Response Topic、Correlation Data、全部 User Property（保持顺序与重复）。
  - `Publication Expiry Interval` 存在时计算 `expiryAtMillis = receivedAtMillis + interval*1000`；interval=0 时 `expiryAtMillis = receivedAtMillis`。
  - 读取 Subscription Identifier 列表（仅用于会话消息）。
  - 明确忽略 Topic Alias。
- `static PublishProperties fromWill(MqttSession.Will will, long publishedAtMillis)`：字段来自 `Will`，过期从 Will 实际发布时刻起算。
- `PublishProperties withSubscriptionIdentifiers(List<Integer>)`
- `Long remainingSeconds(long nowMillis)`：`null` 表示不过期；否则 `max(0, ceil((expiryAt-now)/1000.0))`。
- `boolean expired(long nowMillis)`：`expiryAtMillis != null && expiryAtMillis <= nowMillis`。
- `MqttProperties toDeliveryProperties(long nowMillis, MqttProperties extras)`
  - 写入 Payload Format、Content Type、Response Topic、Correlation Data、User Property。
  - 写入剩余 `Publication Expiry Interval`（仅当 `expiryAtMillis != null`）。
  - `extras`（broker 构造的 Subscription Identifier）最后追加。
- `Map<String,String> userPropertiesAsMap()` 与 `String userPropertiesAsJson()`：仅供旧访问器适配。

### 4.2 `SessionMessage` / `RetainMessage`

- 新增 `private PublishProperties properties;` 作为唯一属性事实源。
- 保留 `private String userProperties;` 与 `private List<Integer> subscriptionIdentifiers;` 字段用于旧构造路径；`of(...)` 同时写入新对象与旧字段，`toPublishMessage` 优先使用 `properties`，缺失时回退旧字段并构造 `PublishProperties`。
- 新增 `SessionMessage.of(String clientId, MqttPublishMessage message, long receivedAtMillis)`；旧 2 参数重载以 `System.currentTimeMillis()` 委托。
- 新增 `RetainMessage.of(MqttPublishMessage message, long receivedAtMillis)`；旧重载委托。
- `SessionMessage.toPublishMessage(session)` 在消息过期时返回 `null`；调用方（离线回放、PUBREL 离线分支）跳过并记录 `message_expired` 指标。为避免破坏既有测试，新增 `toPublishMessageOrNull(session)`，旧方法在过期时返回 `null` 并在 Javadoc 注明；所有生产调用点改为判空。
- `RetainMessage.toPublishMessage(...)` 同理：过期返回 `null`。

### 4.3 QoS2 缓存

`MqttSession.qos2MsgCache` 的值改为内部值对象：

```java
record Qos2CacheEntry(MqttPublishMessage message, Long expiryAtMillis) {}
```

- 保留现有 `cacheQos2Msg(int, MqttPublishMessage)`（expiryAt=null）与 `removeQos2Msg(int)`（返回 message、释放 entry）。
- 新增 `cacheQos2Msg(int, MqttPublishMessage, Long expiryAtMillis)` 与 `removeQos2CacheEntry(int)`。
- `PublishProcessor` 的 QoS2 入站路径使用带 expiry 的重载。
- `CommonProcessor` PUBREL 路径取 entry，按剩余值扇出；过期则跳过扇出但仍回 PUBCOMP（客户端已持有消息，只是服务端不再投递）。
- `close()` 释放所有 entry 的 message 引用计数逻辑保持不变。

### 4.4 `MqttSession.Will`

`Will` 保留现有字段以兼容构造，但新增 `PublishProperties toPublishProperties(long publishedAtMillis)`，由 `payloadFormat/contentType/responseTopic/correlationData/userProperties/messageExpiryInterval` 构造；`DefaultSessionManager.publishWill` 统一走该模型。后续可删除散落字段（本阶段不删）。

## 5. Message Expiry 语义

### 5.1 入站

- `Publication Expiry Interval` 缺省：不设置过期。
- interval=0：`expiryAt = now`，在线、共享、离线及保留路径均不再投递。
- interval>0：正常计算绝对时间；在线投递前同样校验 deadline，尚未开始的过期投递必须取消。

### 5.2 在线扇出

- QoS0/1：在 `PublishProcessor` 接收时解析一次 `PublishProperties`，每个目标通过 `wrapPublishMessage(..., expiryAt, now)` 回填剩余值。
- QoS2：入站时把 `expiryAt` 存入 `Qos2CacheEntry`；PUBREL 扇出时按当前时间回填。
- 合并投递的 Subscription Identifier 由 `SubscriptionDelivery.plan` 生成，追加在属性末尾。

### 5.3 离线队列

- `SessionMessage.of(..., receivedAt)` 保存 `expiryAt`。
- `DefaultMessageRegistry.getSessionMessage` 出队时过滤 `expired(now)`，并扣减 `totalOfflineCounter`；记录 `message_expired`。
- `saveSessionMessage` 收到已过期消息时直接丢弃并扣减计数（避免入队即过期）。
- 离线回放时 `toPublishMessage` 计算剩余值；若在回放过程中过期，跳过该条。

### 5.4 保留消息

- `RetainMessage.of(..., receivedAt)` 保存 `expiryAt`。
- `saveRetainMessage`：payload 为空仍表示删除；`expired(now)` 时删除同主题旧消息且不写入。
- `getRetainMessage`：遍历匹配项时过滤并删除过期项；`planRetained` 再次判空/过期，双保险。
- 保留消息下发时回填剩余值；剩余值为 0 仍可下发（语义上即将过期），与在线扇出一致。

### 5.5 Will

- Will 发布时刻 `publishedAt` 起算 `expiryAt = publishedAt + messageExpiryInterval*1000`。
- 若 Will retain=true：先构造带属性的 `PublishMessage`，走在线扇出与 `RetainMessage.of(..., publishedAt)`；`expiryAt` 已过期则不写保留表。
- 既有“retained Will 不落库”的限制在本阶段顺带补齐：`publishWill` 在 retain=true 时调用 `messageRegistry.saveRetainMessage`。若不希望扩大范围，可保持现状并在残余中声明；本设计选择补齐，因为属性持久化已覆盖该路径。

### 5.6 集群

- `HeapMqttMessage.properties` 已改为 `PublishProperties` 值对象（不再直接承载 Netty `MqttProperties`），经 Jackson `@JsonCreator`/`@JsonProperty` 完成序列化与反序列化；`payloadFormat`、`contentType`、`responseTopic`、`correlationData`、重复且有序的 `userProperties`、`expiryAtMillis`、`subscriptionIdentifiers` 均可往返。
- `HeapMqttMessage.timestamp` 表示发布时刻；`properties` 携带完整属性。
- 发送端在 `PublishProcessor.processAuthorized` 以 `PublishProperties.fromPublish(..., timestamp)` 构造属性，并由 `PublishProcessor.spreadCluster` 剥离发布端 Subscription Identifier（`withSubscriptionIdentifiers(List.of())`）后构建 `HeapMqttMessage`；`MessageProxy` 不再承担集群扩散。集群消息不携带发布端 SID。
- 接收端 `ClusterReceiver` 用 `toDeliveryProperties(receivedAt, null)` 按绝对 deadline 回填剩余秒，不重新起算 interval；`expiryAtMillis` 只按传输延迟扣减一次。
- 若 `timestamp` 缺失（0），按当前时间处理并记录一次调试日志。

## 6. Reason Code 与诊断属性

### 6.1 Reason Code 矩阵

| 报文 | 场景 | Code |
| --- | --- | --- |
| PUBACK/PUBREC | 成功且有匹配订阅 | `0x00` |
| PUBACK/PUBREC | 成功但无匹配订阅 | `0x10` No matching subscribers |
| PUBACK/PUBREC | ACL 拒绝 | `0x87` Not authorized |
| PUBACK/PUBREC | Response Topic 非法 | `0x90` Topic Name Invalid |
| PUBREC | QoS2 缓存配额满 | `0x97` Quota exceeded（PUBACK 无对应配额路径） |
| PUBCOMP | PUBREL packetId 无缓存 | `0x92` Packet Identifier Not Found |
| UNSUBACK | 每个 filter 删除成功 | `0x00` Success |
| UNSUBACK | 每个 filter 原本不存在 | `0x11` No subscription existed |
| SUBACK | 沿用 Phase C：授予 QoS / `0x87` / 其他拒绝码 | 不变 |
| CONNACK/DISCONNECT | 沿用现有码，仅补诊断属性 | 不变 |

- “无匹配订阅”以 `SubscriptionDelivery.plan` 之前 `topicRegistry.getSubscribesByTopic(...)` 的结果为准：`Set.isEmpty()` 即无匹配。集群转发/定向投递不改变该判定。
- PUBACK/PUBREC 的 `0x10` 仅在 v5 会话使用；v3 保持无 reason code 的报文形态。
- PUBCOMP `0x92` 仅在 v5 且 `removeQos2CacheEntry` 返回 null 时使用。

### 6.2 `MqttMessageBuilder` 重载

新增带 `MqttProperties` 的重载，旧方法委托 `NO_PROPERTIES`：

- `publishAckMessage(int messageId, byte reasonCode, MqttProperties properties)`
- `publishRecMessage(int messageId, byte reasonCode, MqttProperties properties)`
- `publishRelMessage(int messageId, byte reasonCode, MqttProperties properties)`（PUBREL 由服务端发出时使用）
- `publishCompMessage(int messageId, byte reasonCode, MqttProperties properties)`
- `subAckMessage(int messageId, List<Integer> reasonCodes, MqttProperties properties)`
- `unsubAckMessage(int messageId, List<Integer> reasonCodes, MqttProperties properties)`
  - v5：`MqttMessageIdAndPropertiesVariableHeader` + `MqttUnsubAckPayload(Iterable<Short>)`
  - v3：保持无 payload 的旧形态
- `disconnectMessage(byte reasonCode, MqttProperties properties)`
- `connectAckMessage(..., MqttProperties extraProperties)` 已存在，继续使用。

### 6.3 诊断属性构造

新增 `plus.jmqx.broker.mqtt.message.ReasonProperties`（或 `ControlPacketProperties`）工具：

```java
static MqttProperties build(MqttConnection connection, int reasonCode,
                            String defaultReason,
                            MqttConfiguration config)
```

规则：

- 仅 PUBACK/PUBREC/PUBREL/PUBCOMP/SUBACK/UNSUBACK 受 `Request Problem Information=0` 抑制；CONNACK 与 DISCONNECT 按 MQTT 5 规范不受该开关限制。
- 仅当 `reasonCode >= 0x80` 时附带诊断属性；成功路径 `0x00/0x10/0x11/0x01/0x02` 不附带。
- `config.isReasonStringEnabled()` 为 true 时写入 Reason String：优先 `config.getReasonStrings().get(code)`，否则使用内置默认文案（如 `0x87 -> "Not authorized"`）。
- `config.getServerUserProperties()` 非空时逐条写入 User Property。
- v3 会话一律返回 `NO_PROPERTIES`。

### 6.4 应用点

- `PublishProcessor.sendRejectAck`：ACL 拒绝使用 `0x87` + 诊断属性。
- `PublishProcessor.processAuthorized`：PUBACK/PUBREC 根据匹配集合回 `0x00/0x10`；PUBREC 配额满 `0x97`。
- `CommonProcessor` PUBREL：无缓存回 PUBCOMP `0x92`；有缓存回 `0x00`。
- `UnsubscribeProcessor`：先查询订阅是否存在，再删除；按 filter 生成 reason codes；v5 使用新 UNSUBACK 形态。
- `ConnectProcessor`：CONNACK 失败路径附带 Reason String/User Property；解析并保存 `Request Problem Information`、`Request Response Information`。
- 服务端主动 DISCONNECT（协议错误、QoS 不支持、Receive Maximum 超限、decode 失败、Topic Alias 非法、takeover）：使用 `ReasonProperties.buildAlways(...)` 构造诊断属性后经 `closeWithDisconnect` 或 `writeAndClose(MqttMessageBuilder.disconnectMessage(...))` 下发，**不受** `Request Problem Information` 抑制。
- SUBACK 拒绝：`SubscribeProcessor` 使用 `ReasonProperties.build(connection, version, denyReasonCode, config)` 构造诊断属性（如 `0x87` Not authorized），**受** `Request Problem Information` 控制，RPI=0 时抑制。
- `PUBACK/PUBREC/PUBREL/PUBCOMP` 的错误路径同样接入 `ReasonProperties`；`UNSUBACK` 仅回逐 filter reason code（`0x00`/`0x11`），不带诊断属性；成功路径不带诊断。

## 7. Request/Response

- `MqttConnection` 新增 `boolean requestProblemInformation`（默认 true）与 `boolean requestResponseInformation`（默认 false）。两者属于 CONNECT 所在网络连接，不写入共享会话，避免会话复用/接管后继承旧连接的声明。
- CONNECT 解析：
  - `Request Problem Information` 缺省为 1；显式 0 时保存 false。
  - `Request Response Information` 缺省为 0；显式 1 时保存 true。
  - 解析发生在鉴权前，写入本次 CONNECT 的 `source` 连接；拒绝路径同样可读取。
- CONNACK：
  - 仅当来源连接的 `requestResponseInformation == true` 且 `config.responseInformation` 非空时，写入 `Response Information` 字符串属性。
  - 拒绝路径不写 Response Information。
- PUBLISH：
  - Response Topic 必须非空且不含 `+`/`#`；非法时 v5 QoS1/2 回 `0x90` + 诊断属性，QoS0 发 DISCONNECT `0x82` 并关闭；v3 不校验（v3 无该属性）。
  - Response Topic / Correlation Data 进入 `PublishProperties`，随在线、离线、保留、QoS2、Will 全链路保留。
- 不校验 Correlation Data 内容；允许任意二进制。

## 8. 配置

`MqttConfiguration` 新增：

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `responseInformation` | `null` | CONNACK Response Information；null 时不下发 |
| `reasonStringEnabled` | `true` | 是否附带 Reason String |
| `reasonStrings` | 空 Map | 按 reason code 覆盖默认文案 |
| `serverUserProperties` | 空 Map | 控制包附加 User Property |

配置通过现有 `MqttConfiguration` 的 getter/setter 暴露，不新增 YAML 必填项；`null` 与空集合等价处理。

## 9. 文件影响

### 9.1 新增

- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/PublishProperties.java`
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/UserPropertyPair.java`（record）
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/ReasonProperties.java`
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageExpiry.java`（过期计算与剩余值工具）
- 对应单元测试：`PublishPropertiesTest`、`ReasonPropertiesTest`、`MessageExpiryTest`

### 9.2 修改

- `SessionMessage`、`RetainMessage`、`MqttSession`（QoS2 entry）、`MqttConnection`（请求标志）、`MqttSession.Will`
- `PublishProcessor`、`CommonProcessor`、`UnsubscribeProcessor`、`ConnectProcessor`
- `MqttMessageBuilder`、`MessageUtils`、`DefaultMessageRegistry`
- `DefaultSessionManager`（Will 过期与 retained Will）
- `MqttConfiguration`
- 网络测试客户端 `RawMqttClient`（如有必要增加带属性的 ACK/UNSUBACK 辅助）
- `jmqx-broker/README.md`、路线图、本设计文档

### 9.3 不修改

- `jmqx-client`、公开 SPI 的方法签名（只新增重载/字段）
- 集群消息格式（复用现有字段）

## 10. 测试与验收

### 10.1 单元测试

- `PublishPropertiesTest`：字段往返、User Property 顺序与重复 key、Correlation Data 防御性拷贝、expiry 计算与剩余值、Topic Alias 忽略。
- `MessageExpiryTest`：interval=0、递增剩余值、跨秒边界、`null` 不过期。
- `SessionMessageTest` / `RetainMessageTest`：全属性写回、过期返回 null、旧构造路径回退。
- `MqttSessionQos2CacheTest`：带 expiry 缓存、`removeQos2CacheEntry`、`close` 释放。
- `ReasonPropertiesTest`：Problem Information=0 抑制、成功路径不附带、错误路径默认文案/自定义文案/User Property、v3 返回空。
- `UnsubscribeProcessorTest`：`0x00/0x11` 组合、v5/v3 报文形态。
- `PublishProcessorTest`：无匹配订阅 `0x10`、Response Topic 非法 `0x90`、QoS0 断开 `0x82`。
- `CommonProcessorTest`：PUBREL 无缓存 `0x92`。
- `DefaultSessionManagerTest`：Will 属性全量进入投递；retained Will 写入/过期删除。

### 10.2 网络测试（`jmqx.network.tests`）

新增 `Mqtt5PropertyPersistenceTest`（或扩展现有网络测试类）：

1. 保留消息携带 Payload Format/Content Type/Response Topic/Correlation Data/重复 User Property，订阅后完整收到。
2. 离线队列同样属性保真，重连后收到。
3. Message Expiry：发送 interval=2 的消息，离线 3 秒后重连不再收到；保留消息过期后新订阅不再收到。
4. PUBACK 成功且有订阅回 `0x00`；无订阅回 `0x10`。
5. UNSUBACK：存在订阅回 `0x00`，不存在回 `0x11`；混合场景按 filter 顺序返回。
6. PUBCOMP：客户端发送未知 packetId 的 PUBREL，v5 收到 `0x92`。
7. CONNACK：Request Response Information=1 且配置了 responseInformation 时收到 Response Information；=0 时不收到。
8. Request Problem Information=0：ACL 拒绝等错误路径不带 Reason String/User Property；=1 时带。
9. Response Topic 含通配符：QoS1 收到 PUBACK `0x90`，消息不投递。

### 10.3 回归与验收

- `mvn -pl jmqx-broker test`
- `mvn -pl jmqx-broker -Djmqx.network.tests=true test`
- `mvn -pl jmqx-broker -Djmqx.integration.tests=true test`
- `mvn -pl jmqx-client -am -Djmqx.integration.tests=true test`
- `mvn -pl jmqx-client -Dtest='*IT' test`
- `MqttLoadBenchmarkTest` ≥ Phase D 前基线 90%

实际结果（2026-12-06，Darwin 27.2.1 arm64 / OpenJDK 17.0.17 LTS / Apple M1 Max）：

| 命令 | Tests run | Failures | Errors | Skipped | 耗时 |
| --- | --- | --- | --- | --- | --- |
| `mvn -pl jmqx-broker test` | 373 | 0 | 0 | 71 | 27.15s |
| `mvn -pl jmqx-broker -Djmqx.network.tests=true test` | 373 | 0 | 0 | 7 | 1:07 |
| `mvn -pl jmqx-broker -Djmqx.integration.tests=true test` | 373 | 1 | 0 | 65 | 11:03 |
| `mvn -pl jmqx-client -am -Djmqx.integration.tests=true test` | broker 373 + client 41 | 0 | 0 | broker 65 + client 0 | 11:54 |
| `mvn -pl jmqx-client -Dtest='*IT' test` | 39 | 0 | 0 | 4 | 4.84s |

- 集成组唯一失败为 `MassiveConnectionTest`：10000 连接尾部 4 个 `Connection reset by peer`（macOS `kern.ipc.somaxconn=128` 的 accept 队列压力）；单独复跑该用例 10000 连接 / 0 错误通过，且同一用例在 client `-am` 集成组再次通过，判定为环境抖动而非代码回归。client IT 的 4 个跳过为需要第三方 Broker 的 `*ThirdPartyIT`。
- 基准（`MqttLoadBenchmarkTest`，`subs=10`、`pubs=1`、`messages=5000`、`payload=32B`、`port=18830`）：基线 `98731a2` 临时 worktree 3 次 7221/6962/7204（中位数 7204 msg/s），HEAD `bc51d53` 3 次 7453/6689/7164（中位数 7164 msg/s）；中位数比 **99.44%**，最好值比 103.21%，均值比 99.62%，满足 ≥90% 要求。
- 验收清单：
  - [x] 保留消息/离线队列全属性保真；
  - [x] Message Expiry 剩余值正确、过期丢弃；
  - [x] PUBACK/PUBREC `0x10`、UNSUBACK `0x11`、PUBCOMP `0x92` 测试闭环；
  - [x] Reason String/User Property 默认仅错误路径且受 Problem Information 控制；
  - [x] CONNACK Response Information 与 Request/Response 属性透传；
  - [x] v3 报文形态无新增属性/原因码。

终审修复回归（2026-12-06，Darwin 27.2.1 arm64 / OpenJDK 17.0.17 LTS / Apple M1 Max / Maven 3.9.12）：

| 命令 | Tests run | Failures | Errors | Skipped | 耗时 |
| --- | --- | --- | --- | --- | --- |
| `mvn -pl jmqx-broker test` | 395 | 0 | 0 | 71 | 27.55s |
| `mvn -pl jmqx-broker -Djmqx.network.tests=true test` | 395 | 0 | 0 | 7 | 1:14 |
| `mvn -pl jmqx-broker -Djmqx.integration.tests=true test` | 395 | 0 | 0 | 65 | 11:56 |
| `mvn -pl jmqx-client -am -Djmqx.integration.tests=true test` | broker 395 + client 41 | 0 | 0 | broker 65 + client 0 | 11:56 |
| `mvn -pl jmqx-client -Dtest='*IT' test` | 39 | 0 | 0 | 4 | 4.51s |
| `mvn -pl jmqx-cluster test` | 12 | 0 | 0 | 8 | 0.97s |
| `mvn -pl jmqx-cluster -am -Dtest='BootstrapTest#testPublishToClientCluster' -DfailIfNoTests=false -Djmqx.integration.tests=true test` | broker 0 + cluster 1 | 0 | 0 | 0 | 6.77s |

- 本轮集成组 `MassiveConnectionTest` 一次通过，未复现 macOS accept 队列抖动。
- 基准（参数同上）：HEAD `284aaea` 3 次 6986/7101/7294（中位数 7101 msg/s），Phase D 前基线 7204 msg/s，中位数比 **98.57%**，满足 ≥90% 要求。
- 终审修复覆盖：集群属性 `PublishProperties` 编解码、扩散后移到授权与配额校验之后、QoS2 接受顺序、DISCONNECT/SUBACK 诊断；本轮回归未发现源码/测试回归。

## 11. 已知残余

- `MessageRegistry` 内存实现：进程重启后离线消息、保留消息及绝对过期时间全部丢失，跨重启持久化留给后续存储扩展。
- Topic Alias 不持久化；离线/保留回放不保留入站别名。
- Payload Format=1 不校验实际 UTF-8 内容。
- 集群转发依赖 `HeapMqttMessage.timestamp`；若上游未设置 timestamp，按接收时间计算，可能与源节点剩余值有偏差。
- 保留消息 / 离线队列的 Message Expiry 清理为惰性（读取或入队时判断），不额外启动全量扫描；过期项在被访问前可能暂占内存。
- 既有残余不在本阶段扩大：集群 No Local 不抑制、订阅标识符跨重启不持久化、异步 ACL apply 顺序不保证、空 SUBSCRIBE/空 filter 未显式拒绝。
- 待发队列（出站流控排队）会把已回填的剩余秒重新起算绝对 deadline，可能延后约 1s。
- Will Response Topic 目前未做空/通配符校验。
- 带诊断的 DISCONNECT/SUBACK/PUBACK 等未校验客户端 Maximum Packet Size（与 CONNACK 不同，属既有系统性缺口）。
- 集群节点时钟偏差会影响绝对 deadline（既有设计取舍）。
- Will 仅在本地节点按在线订阅者 fan-out，不参与集群扩散。

## 12. 实现拆分建议

1. **D1 属性模型**：`PublishProperties`/`UserPropertyPair`、`SessionMessage`/`RetainMessage` 迁移、旧访问器适配、单元测试。
2. **D2 Message Expiry**：`MessageExpiry`、QoS2 缓存 entry、在线/离线/保留/Will/集群路径接入、过期清理与指标。
3. **D3 Reason Code 与诊断属性**：`MqttMessageBuilder` 重载、`ReasonProperties`、PUBACK/PUBREC/PUBCOMP/UNSUBACK/CONNACK/DISCONNECT 接入、配置项。
4. **D4 Request/Response**：CONNECT 标志、CONNACK Response Information、Response Topic 校验与全链路属性保真。
5. **D5 网络闭环与回归**：`Mqtt5PropertyPersistenceTest`、v3 兼容、全量回归、基准、README/路线图/验收记录。
