# jmqx-broker — 核心 MQTT Broker 库

Jmqx 的核心模块，提供完整的 MQTT Broker 实现。作为一个可内嵌的库，为应用提供 MQTT 设备接入能力。

## 功能特性

- **多协议支持**：同时支持 MQTT、MQTTS（TLS）、MQTT-WebSocket、MQTT-WSS 四种传输层
- **MQTT 协议版本**：支持 v3.1、v3.1.1、v5（[v5 部分实现，详见下表](#mqtt-v5-特性支持)）
- **可插拔鉴权**：通过 `AuthManager` SPI 自定义设备连接鉴权
- **主题访问控制**：通过 `AclManager` SPI 自定义发布/订阅权限
- **设备生命周期钩子**：通过 `PlatformDispatcher` 监听设备上线、下线、消息上报
- **命名空间隔离**：同一进程内可通过不同命名空间启动多个独立 Broker 实例
- **速率限制**：内置令牌桶实现连接速率控制
- **海量设备支撑**：可配置最大连接数、离线消息上限、飞行窗口上限、订阅上限等
- **指标 SPI**：`MetricsManager` 可替换的监控指标实现
- **消息拦截器链**：支持自定义拦截器处理消息分发管线
- **定向下发**：支持通过 clientId 向指定设备下发消息；**目标须已订阅该主题**（未订阅则不下发，符合 MQTT 订阅语义），走完整分发管线（含 ACL）

## MQTT v5 特性支持

线格式编解码基于 Netty `MqttDecoder` / `MqttEncoder`，可接受 `protocolLevel=5` 的连接；业务层已消费主要 MQTT 5 Properties 语义（PUBLISH 属性持久化、Message Expiry、Reason Code 与诊断属性），详见下表。图例：✅ 已支持 · ⚠️ 部分支持 · ❌ 未支持。

| 特性                                                         | 状态 | 说明                                                                                                                                                                                 | 应用场景                                                |
|--------------------------------------------------------------|------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------|
| 协议握手 / 线格式编解码                                      | ✅   | CONNECT `protocolLevel=5` 可接入；编解码由 Netty MQTT codec 完成                                                                                                                     | 设备/网关以 MQTT 5 客户端接入 Broker                    |
| WebSocket 子协议协商                                         | ✅   | 按 OASIS MQTT 第 6 章校验 `Sec-WebSocket-Protocol`（含 v5）                                                                                                                          | 浏览器或经 WS 代理的 MQTT 连接                          |
| CONNACK Reason Code（3.x→5 映射）                            | ✅   | 如 Identifier Rejected → Client Identifier Not Valid 等                                                                                                                              | 客户端按标准码区分拒绝原因并提示/重试                   |
| CONNACK `Retain Available`                                   | ✅   | 固定宣告为 `1`，与 Retain 实现一致                                                                                                                                                   | 客户端获知可使用 Retain 能力                            |
| CONNACK `Shared Subscription Available`                      | ✅   | 固定宣告为 `1`；共享订阅支持组内轮询与集群 best-effort 选路                                                                                                                          | 多消费者负载均衡消费同一主题                            |
| Session Taken Over（DISCONNECT `0x8E`）                      | ✅   | `ConnectMode.KICK` 踢旧连接时先下发再关 TCP                                                                                                                                          | 同 `clientId` 重连/互踢，旧端可感知被接管               |
| ACL 拒绝 Reason Code                                         | ✅   | PUBACK/PUBREC、SUBACK 使用 `0x87` Not Authorized（仅 MQTT 5 会话）                                                                                                                   | 发布/订阅鉴权失败时客户端明确无权限                     |
| Retain 消息                                                  | ✅   | 与 `Retain Available=1` 一致                                                                                                                                                         | 新订阅者立即拿到主题最新状态（如设备影子）              |
| 通配符订阅 `+` / `#`                                         | ✅   | 主题树已实现；CONNACK 宣告 `Wildcard Subscription Available=1`                                                                                                                       | 按层级批量订阅（如 `device/+/status`）                  |
| User Property（PUBLISH）                                     | ✅   | 在线扇出、离线队列、保留消息、QoS2 缓存与 Will 透传 Payload Format / Content Type / Response Topic / Correlation Data / User Property；集群转发携带完整 PUBLISH 属性（`PublishProperties` 序列化，重复且有序的 User Property、Correlation Data、Expiry 均保留）；Subscription Identifier 在在线/离线投递时按匹配订阅生成，保留消息按规范剥离、Will 不适用；Topic Alias 为连接级属性，不持久化 | 业务自定义元数据随消息传递（如 traceId、租户）          |
| Clean Start / 会话持久化                                     | ✅   | 按 Clean Start 位丢弃/恢复会话；Session Expiry 默认 0（不设置时断线即清理）                                                                                                          | 断线后是否保留订阅/离线消息（粗粒度）                   |
| CONNACK 其它 Properties                                      | ✅   | 下发 Receive Maximum、Maximum Packet Size、Topic Alias Maximum、Server Keep Alive；Maximum QoS 仅在 <2 时下发（=2 按规范省略）；`Wildcard Subscription Available` 与 `Subscription Identifier Available` 固定宣告为 `1`。按 CONNECT `Request Response Information` 下发 `Response Information`（配置非空时） | 能力协商、限流、别名上限等高级会话参数                  |
| CONNACK `sessionPresent`                                     | ✅   | 按 Clean Start / cleanSession 与已有会话恢复状态设置；MQTT 3.1 的保留位不写                                                                                                           | 客户端判断是否复用了服务端持久会话                      |
| Session Expiry Interval                                      | ✅   | CONNECT / DISCONNECT 均支持；maxSessionExpiryInterval 可截断；CONNECT 为 0 时忽略 DISCONNECT 的覆盖                                                                                  | 指定会话在断线后保留多久再清理                          |
| Will Delay / Will Properties                                 | ✅   | 支持 Will Delay（受 Session Expiry 封顶）与 v5 Will Properties；0x00 正常断开不发布，0x04 按延迟发布                                                                                 | 短暂闪断不误发遗愿；遗愿带额外属性                      |
| Topic Alias                                                  | ✅   | 入站别名解析与出站自动分配（LRU + 在途 pin）；别名按连接维护、不持久化                                                                                                                | 高频短报文用数字别名压缩主题名，省带宽                  |
| Subscription Identifier                                      | ✅   | SUBSCRIBE 报文级标识符，取值 1..268435455，每个 SUBSCRIBE 报文最多一个；重叠订阅合并投递时携带全部匹配 ID（并集）。离线队列在内存中保留标识符，跨进程重启不持久化（残余）                     | 一条 PUBLISH 对应多个订阅时客户端按 ID 分发处理         |
| Shared Subscription（`$share/...`）                          | ✅   | `$share/{shareName}/{filter}` 解析与校验；组内在线成员轮询；集群按组选择节点并通过定向 `PUBLISH_SHARED` 投递；离线成员不排队、不投递 retained；v5 非法 filter 返回 SUBACK `0x8F`（v3 回退 `0x80`），v5 No Local=1 断开 `0x82`；支持 SID/RAP/QoS0/1/2 与 v3 客户端                                                                 | 多消费者负载均衡消费同一主题                            |
| 订阅选项（No Local / Retain As Published / Retain Handling） | ✅   | 支持 No Local / RAP / Retain Handling；重叠订阅合并为单条 PUBLISH，取匹配订阅的最大授予 QoS，再与发布 QoS 取小（受发布 QoS 封顶）、RAP 任一为 1 则保留 RETAIN、Subscription Identifier 取并集 | 不收自己发的消息、保留原 Retain 标志、控制是否收 Retain |
| Request/Response（Response Topic / Correlation Data 等）     | ✅   | Response Topic / Correlation Data 随在线、离线、保留、QoS2 与 Will 透传；集群转发经 `PublishProperties` 序列化往返，属性在跨节点投递后保持；CONNACK 按 `Request Response Information` 下发 `Response Information`；Response Topic 校验非法通配符（v5 QoS1/2 回 `0x90`，QoS0 断开 `0x82`）；不含完整 RPC/超时/回复路由 | MQTT 上的 RPC/请求响应关联                              |
| Receive Maximum / 协议流控                                   | ✅   | 双向：入站配额超限 DISCONNECT `0x93`；出站按客户端 Receive Maximum 排队并在 ACK 后排空，`maxPendingMessages` 限定队列；QoS1/2 在途消息跨重连不重放（既有残余）                              | 限制飞行中 QoS>0 报文数，防接收端过载                   |
| Assigned Client Identifier                                   | ✅   | 空 clientId 按协议分配并通过 CONNACK 回传（v5）；v3.1.1 仅内部生成、不宣告                                                                                                           | 匿名/临时客户端由 Broker 分配 ID                        |
| Enhanced Authentication（AUTH 包）                           | ✅   | 支持 CONNECT 阶段多轮 AUTH（0x18）、连接后重认证（0x19）、内置 SCRAM-SHA-256（verifier 存储，无 channel binding）、Provider SPI 与认证线程池卸载；错误码 0x8C（未知方法）/0x81（格式错误）/0x82（协议错误）/0x87（凭据错误）；认证成功后才建立/恢复/接管会话，失败不占用新 clientId、不主动 KICK 其它连接、关闭该 TCP；重认证期间仅接受 AUTH，其他报文 0x82、失败 0x87 | SCRAM、挑战应答等多轮增强认证                           |
| UNSUBACK / 成功路径 PUB* Reason Code                         | ✅   | PUBACK 区分 `0x00`/`0x10`/`0x87`/`0x90`，PUBREC 另有 QoS2 配额 `0x97`；SUBACK 拒绝码 `0x87` 附带诊断属性；UNSUBACK 按 filter 回 `0x00`/`0x11`；PUBCOMP 未知 packetId 回 `0x92`；服务端主动 DISCONNECT（协议错误、QoS 不支持、Receive Maximum、decode、Topic Alias、takeover）附带诊断属性且不受 Request Problem Information 抑制                                             | 成功/失败路径统一用 Reason Code 诊断                    |
| Reason String / 控制包 User Property                         | ✅   | 默认仅在错误/非成功路径（reasonCode ≥ `0x80`）附带；SUBACK 与 PUB* 等受 CONNECT `Request Problem Information` 抑制，主动 DISCONNECT 不受该开关限制；SUBACK 拒绝与主动 DISCONNECT 均已接入；`reasonStringEnabled=false` 时仍保留下发 User Property；Reason String 文案与附加 User Property 均可配置                                                                 | 给人读的失败说明、控制面扩展元数据                      |
| Message Expiry                                               | ✅   | 接收时按 `Publication Expiry Interval` 计算绝对 deadline；投递时回填剩余秒数；过期消息不入离线队列、保留消息惰性清理；进程重启后不保留                                                                 | 控制消息有效期，避免陈旧数据下发                        |

> 会话状态仅存内存；QoS1/QoS2 飞行态跨重连不恢复（断连即清理）；集群节点间不共享会话。
> Will 不写离线队列；普通订阅的 Will 仅在本地节点按在线订阅者 fan-out，不参与集群扩散；共享订阅的 Will 通过 best-effort `PUBLISH_SHARED` 投递到远程共享组（目标节点无成员或退出时丢弃）。retain=true 的遗愿（未过期时）写入保留消息表；会话过期或集群同 ID 接管会清空离线队列。
> 共享订阅为在线语义：离线成员不参与选路、不进入离线队列；共享订阅不投递 retained。集群共享投递是 best-effort，目标节点无成员或节点退出时该组消息丢弃，不回退广播。
> 自定义客户端若依赖上表 ❌ / ⚠️ 项，请先按实际行为验证，或停留在 MQTT 3.1.1。`jmqx-client` 的 v5 API 能力面更宽，**仍受本 Broker 实现范围约束**。

### 增强认证

增强认证通过 `EnhancedAuthProvider` SPI 接入：CONNECT 携带 Authentication Method 时启动多轮交换，连接建立后可由客户端发送 AUTH `0x19` 发起重认证。可通过 `Bootstrap(config, List<EnhancedAuthProvider>)` 或 `Bootstrap(config, AuthManager, List)` 显式装配 Provider 列表；传入 `null` 时按 SPI 发现。

注意：内置 `ScramSha256AuthProvider` 未通过 SPI 自动注册，`Bootstrap(config)` 的 SPI 发现结果为空注册表，必须显式传入 Provider 列表（或由应用自行注册 `META-INF/services/plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider`）。

- 内置 `ScramSha256AuthProvider` 使用 `ScramCredentialStore` 只读取 verifier（`salt` / `iterations` / `StoredKey` / `ServerKey`），不保存或校验明文密码。默认 `InMemoryScramCredentialStore` 为空，生产环境需实现 `ScramCredentialStore` 并注入，或通过上述构造函数显式传入 Provider 列表。
- SCRAM 用户名限制：原始 `n=` 值须为可打印 ASCII（`0x21..0x7E`）；字面逗号/等号需以 `=2C`/`=3D` 转义；unescape 后按字节原样比较，不做 SASLprep。
- 不支持 `SCRAM-SHA-256-PLUS` 与 channel binding。
- 认证成功后才建立、恢复或接管会话；认证失败不会占用新 clientId、不会主动 KICK 其它连接；同一 TCP 上的拒绝会关闭该 TCP。
- 重认证不重建会话、不重跑 ACL、不清空离线队列；重认证失败按服务端主动断开处理，Will 按正常断线规则可发布。
- 重认证期间仅接受 AUTH 报文，其他报文按协议错误 `0x82` 断开；认证失败与超时按 `0x87` 断开。

## 架构概览

```
┌─────────────────────────────────────────────┐
│                 Bootstrap                   │
│  (服务入口，组装 Transport + 依赖注入)         │
└──────────────┬──────────────────────────────┘
               │
    ┌──────────┼──────────┐
    ▼          ▼          ▼
┌────────┐┌────────┐┌────────┐
│ MQTT   ││ MQTTS  ││ MQTT-  │
│ TCP    ││ TLS    ││ WS/WSS │
└───┬────┘└───┬────┘└───┬────┘
    │         │         │
    └─────────┼─────────┘
              ▼
┌─────────────────────────┐
│    MessageDispatcher    │
│  (消息分发 + 拦截器链)    │
└─────────┬───────────────┘
          │
          ▼
┌─────────────────────────┐
│  MessageProcessor 集合   │
│  (Connect / Publish /   │
│   Subscribe / Unsub     │
│   PubAck / ...)          │
└─────────────────────────┘
```

## 核心组件

| 组件                 | 说明                                                                 |
|----------------------|----------------------------------------------------------------------|
| `Bootstrap`          | 服务入口，接收 `MqttConfiguration` 及用户 SPI 实现，启动四种传输层   |
| `Transport`          | 传输层抽象，实现 TCP/TLS/WS/WSS 四种 Netty 服务                      |
| `MessageDispatcher`  | 消息分发器，根据 MQTT 消息类型路由到对应 Processor                   |
| `MessageProcessor`   | 消息处理器，处理 Connect/Publish/Subscribe/Unsubscribe 等            |
| `SessionRegistry`    | 会话注册中心，管理 clientId 与连接的映射                             |
| `TopicRegistry`      | 主题注册中心，管理主题订阅关系                                       |
| `MessageRegistry`    | 消息注册中心，管理 Retain 消息                                       |
| `AclManager`         | 主题访问控制 SPI                                                     |
| `AclExecutor`        | ACL 卸载执行器（独立线程池，避免阻塞 jmqx-publish/control）          |
| `AuthManager`        | 设备连接鉴权 SPI                                                     |
| `AuthExecutor`       | 鉴权卸载执行器（独立线程池，与 ACL 池隔离）                          |
| `PlatformDispatcher` | 设备生命周期事件回调 SPI（CONNECT/DISCONNECT/LOST/PUBLISH/`onPing`） |
| `MetricsManager`     | 指标收集 SPI                                                         |
| `Interceptor`        | 消息分发拦截器链 SPI                                                 |

## 快速开始

```xml
<dependency>
    <groupId>plus.jmqx.iot</groupId>
    <artifactId>jmqx-broker</artifactId>
    <version>1.4.22</version>
</dependency>
```

```java
// @formatter:off
MqttConfiguration config = new MqttConfiguration();
Bootstrap bootstrap = new Bootstrap(config);
bootstrap.startAwait();
// @formatter:on
```

详细用法参见项目根目录 README.md。

## 配置项

通过 `MqttConfiguration`（Java）或 Spring 示例中的 `jmqx.*` 属性注入。下表默认值以 `MqttConfiguration` 字段默认值为准；`N` 表示 `Runtime.availableProcessors()`。

### 端口与传输

| 字段（Java）          | Spring 示例属性                  | 说明                         | 默认值           |
|-----------------------|----------------------------------|------------------------------|------------------|
| `port`                | `jmqx.tcp.port`                  | MQTT TCP 端口                | `1883`           |
| `securePort`          | `jmqx.tcp.secure-port`           | MQTTS 端口                   | `8883`           |
| `websocketPort`       | `jmqx.tcp.websocket-port`        | MQTT over WebSocket 端口     | `1884`           |
| `websocketSecurePort` | `jmqx.tcp.websocket-secure-port` | MQTT over WSS 端口           | `8884`           |
| `websocketPath`       | `jmqx.tcp.websocket-path`        | WebSocket 路径               | `/mqtt`          |
| `wiretap`             | `jmqx.tcp.wiretap`               | Netty 二进制日志（需 DEBUG） | `true`           |
| `messageMaxSize`      | `jmqx.tcp.message-max-size`      | 单帧最大字节数；同时作为 CONNACK Maximum Packet Size 宣告 | `4194304`（4MB） |
| `options`             | `jmqx.tcp.options`               | Netty ServerBootstrap Option | —                |
| `childOptions`        | `jmqx.tcp.child-options`         | Netty Child Option           | —                |

### 线程模型

```
EL (jmqx-event-loop) ──emit──► jmqx-publish / jmqx-control (parallel, 非阻塞)
                                    │
         ┌── requiresOffload=false：内联 Auth/ACL（Default*）─────────┐
         └── requiresOffload=true ：Offload → 回流 publish/control ───┘
                                    ▼
              Platform ──► jmqx-dispatch (boundedElastic)
              Cluster  ──► jmqx-cluster  (boundedElastic, 与平台隔离)
```

| 字段（Java）         | Spring 示例属性                 | 说明                                                                    | 默认值             |
|----------------------|---------------------------------|-------------------------------------------------------------------------|--------------------|
| `bossThreadSize`     | `jmqx.tcp.boss-thread-size`     | Netty Boss 线程数                                                       | `N`                |
| `workThreadSize`     | `jmqx.tcp.work-thread-size`     | Netty Worker 线程数                                                     | `max(N*2, 8)`      |
| `businessThreadSize` | `jmqx.tcp.business-thread-size` | 业务 parallel 总数（约 3:1 拆为 `jmqx-publish` / `jmqx-control`）       | `max(N*4, 16)`     |
| `businessQueueSize`  | `jmqx.tcp.business-queue-size`  | 业务分发 Sink 队列容量                                                  | `100000`           |
| `dispatchThreadSize` | `jmqx.tcp.dispatch-thread-size` | 平台回调 `jmqx-dispatch` 线程数；`null`/`<=0` 回退 `businessThreadSize` | 回退 business      |
| `dispatchQueueSize`  | `jmqx.tcp.dispatch-queue-size`  | 平台回调队列容量；`null`/`<=0` 回退 `businessQueueSize`                 | 回退 businessQueue |
| `clusterThreadSize`  | `jmqx.tcp.cluster-thread-size`  | 集群消息扩散 `jmqx-cluster` 线程数（Broker 侧，非 ScaleCube）           | `max(N*2, 8)`      |
| `clusterQueueSize`   | `jmqx.tcp.cluster-queue-size`   | 集群消息扩散队列；`null`/`<=0` 回退 `businessQueueSize`                 | 回退 businessQueue |

> `jmqx-publish` / `jmqx-control` 为 Reactor `newParallel`（假定非阻塞）。`Interceptor` 必须非阻塞，见接口契约。  
> `clusterThreadSize` / `clusterQueueSize` 控制 **PUBLISH/订阅同步等到其它节点的扩散任务** 所用线程池，与下方「集群」节的 `ClusterConfig`（ScaleCube 端口/种子）不同；启用 `jmqx-cluster` 模块时同样生效，详见 [jmqx-cluster README](../jmqx-cluster/README.md#集群配置)。

### 鉴权 / ACL 卸载线程池

用户自定义 `AuthManager` / `AclManager` 可能包含 Feign、DB 等阻塞调用。Broker 会将其切到独立线程池，避免在 `jmqx-publish` / `jmqx-control`（Reactor NonBlocking）上触发 `block()` 异常或拖死心跳。

**Auth 与 ACL 默认使用两套独立线程池**（`jmqx-auth-io-*` / `jmqx-acl-io-*`），避免 PUBLISH 风暴饿死 CONNECT 鉴权。保持专用 `OffloadExecutor`，不使用全局 `Schedulers.boundedElastic()`。

| SPI                                                 | `requiresOffload()` | 行为                                                                |
|-----------------------------------------------------|---------------------|---------------------------------------------------------------------|
| 默认实现 `DefaultAuthManager` / `DefaultAclManager` | `false`             | 在 `jmqx-control` / `jmqx-publish` **内联**校验，无 Offload、无回流 |
| 自定义实现（未覆盖）                                | 默认 `true`         | 走独立 Offload 池；完成后回流对应 Scheduler 再做会话/匹配/fan-out   |

| 字段（Java）        | Spring 示例属性                | 说明                                                 | 默认值         |
|---------------------|--------------------------------|------------------------------------------------------|----------------|
| `authTimeoutMillis` | `jmqx.tcp.auth-timeout-millis` | 鉴权超时（毫秒），超时视为失败                       | `1000`         |
| `authThreadSize`    | `jmqx.tcp.auth-thread-size`    | 鉴权线程池大小（仅 `requiresOffload=true` 时有意义） | `max(N*4, 16)` |
| `authQueueSize`     | `jmqx.tcp.auth-queue-size`     | 鉴权队列容量，满则拒绝连接                           | `200000`       |
| `aclTimeoutMillis`  | `jmqx.tcp.acl-timeout-millis`  | ACL 超时（毫秒），超时视为拒绝                       | `1000`         |
| `aclThreadSize`     | `jmqx.tcp.acl-thread-size`     | ACL 线程池大小（仅 `requiresOffload=true` 时有意义） | `max(N*4, 16)` |
| `aclQueueSize`      | `jmqx.tcp.acl-queue-size`      | ACL 队列容量，满则拒绝发布/订阅                      | `200000`       |

> Spring 示例里 `auth-thread-size` / `acl-thread-size` / `dispatch-thread-size` / `cluster-thread-size` 等为 `0` 时表示不覆盖，沿用 `MqttConfiguration` 默认值（或回退规则）。

### 水位与读写限流

| 字段（Java）           | Spring 示例属性                    | 说明                               | 默认值               |
|------------------------|------------------------------------|------------------------------------|----------------------|
| `lowWaterMark`         | `jmqx.tcp.low-water-mark`          | Netty 写缓冲低水位（字节）         | `65536`（64KB）      |
| `highWaterMark`        | `jmqx.tcp.high-water-mark`         | Netty 写缓冲高水位（字节）         | `1048576`（1MB）     |
| `globalReadWriteSize`  | `jmqx.tcp.global-read-write-size`  | 全局读写限速，`读,写`（字节/秒）   | `10000000,100000000` |
| `channelReadWriteSize` | `jmqx.tcp.channel-read-write-size` | 单连接读写限速，`读,写`（字节/秒） | `10000000,100000000` |

### SSL

| 字段（Java） | Spring 示例属性   | 说明           | 默认值  |
|--------------|-------------------|----------------|---------|
| `sslEnable`  | `jmqx.ssl.enable` | 是否启用 SSL   | `false` |
| `sslCa`      | `jmqx.ssl.ca`     | CA 证书路径    | —       |
| `sslCrt`     | `jmqx.ssl.crt`    | 服务端证书路径 | —       |
| `sslKey`     | `jmqx.ssl.key`    | 服务端私钥路径 | —       |

> Spring 示例额外支持 `jmqx.ssl.mode`（`classpath` / `absolute-path`）解析证书路径。

### 连接行为与容量

| 字段（Java）              | 说明                                                     | 默认值   |
|---------------------------|----------------------------------------------------------|----------|
| `connectMode`             | 重复 `clientId`：`UNIQUE` 拒绝新连接 / `KICK` 踢掉旧连接 | `UNIQUE` |
| `notKickSeconds`          | `KICK` 模式下，连接建立后若干秒内不踢出                  | `30`     |
| `maxConnections`          | 最大连接数，`0`=不限制                                   | `0`      |
| `connectionRateLimit`     | 连接速率上限（连接/秒），`0`=不限制                      | `0`      |
| `maxOfflineQueueSize`     | 每客户端离线消息队列上限，`0`=不限制                     | `0`      |
| `maxTotalOfflineMessages` | 总离线消息上限，`0`=不限制                               | `0`      |
| `maxRetainMessageCount`   | Retain 消息总数上限，`0`=不限制                          | `0`      |
| `maxInflightQos2`         | 每会话 QoS2 飞行窗口，`0`=不限制                         | `0`      |
| `receiveMaximum`          | 服务端入站 Receive Maximum，`1..65535`（`0` 归一化为 `65535`） | `65535`  |
| `maximumQos`              | 服务端支持的最大 QoS（`0`/`1`/`2`，越界归一化为 `2`）     | `2`      |
| `topicAliasMaximum`       | 服务端 Topic Alias 上限（入站与出站分配，`0..65535`）     | `16`     |
| `serverKeepAliveSeconds`  | 服务端覆盖 Keep Alive（秒）：`null`=不覆盖，`0`=禁用，`>0`=覆盖 | `null`   |
| `maxPendingMessages`      | 每会话出站待发队列上限，`0`=不限                          | `10000`  |
| `maxTopicSubscriptions`   | 每会话订阅数上限，`0`=不限制                             | `0`      |
| `metricsEnabled`          | 是否启用指标收集                                         | `false`  |
| `sessionExpirySweepIntervalMillis` | 会话过期/Will Delay 扫描周期（毫秒）             | `1000`   |
| `maxExpiryTasksPerTick`   | 单次扫描最多处理任务数                                   | `10000`  |
| `maxSessionExpiryInterval` | v5 会话过期上限（秒），`0`=不限制                        | `0`      |
| `v3SessionExpirySeconds`  | v3 持久会话过期（秒），`0`=永不过期                      | `0`      |
| `assignedClientIdPrefix`  | 服务端分配 clientId 前缀                                 | `jmqx-`  |
| `enhancedAuthTimeoutSeconds` | 增强认证单轮等待超时（秒），`null`/`<=0` 回退 30      | `30`     |
| `enhancedAuthMaxRounds`   | 增强认证单次交换最大轮次，`null`/`<=0` 回退 10           | `10`     |

### 集群

ScaleCube 成员/种子等字段见 [`jmqx-cluster/README.md`](../jmqx-cluster/README.md#集群配置)，对应 `MqttConfiguration.ClusterConfig`。

与集群相关、但挂在 **Broker TCP/线程** 上的配置（启用集群模块时建议关注）：

| 字段（Java）        | Spring 示例属性                | 说明                                                | 默认值             |
|---------------------|--------------------------------|-----------------------------------------------------|--------------------|
| `clusterThreadSize` | `jmqx.tcp.cluster-thread-size` | 节点间消息扩散专用池 `jmqx-cluster`                 | `max(N*2, 8)`      |
| `clusterQueueSize`  | `jmqx.tcp.cluster-queue-size`  | 扩散任务队列；`null`/`<=0` 回退 `businessQueueSize` | 回退 businessQueue |

完整线程模型见上文 [线程模型](#线程模型)。

## 压力测试

单节点（M1 Mac mini）200 线程持续 600 秒，64 字节负载，稳定达到约 **122,000 msg/s** 吞吐。
集群双节点约 **95,000 msg/s**。详细压测配置与方法见根目录 README。

增强认证专用压测：

```bash
mvn -pl jmqx-broker -Djmqx.enhanced.auth.stress=true -Dtest=EnhancedAuthStressTest test
```

默认 10 分钟、4 线程、每连接 10 次 AUTH `0x19` 重认证；可通过 `-Djmqx.stress.auth.durationSeconds`、`-Djmqx.stress.auth.threads`、`-Djmqx.stress.auth.reauths` 覆盖。M1 Max 实测 11,491 次 SCRAM 握手 + 114,910 次重认证，0 失败，连接 p99 36ms、重认证 p99 37ms，压后 probe 健康。客户端与服务端同 JVM，客户端每次重认证重算 PBKDF2(4096)，吞吐为端到端口径。
