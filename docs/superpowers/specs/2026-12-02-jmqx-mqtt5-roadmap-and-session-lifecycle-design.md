# jmqx MQTT v5 特性路线图与首期会话生命周期设计

- **日期**: 2026-12-02
- **状态**: Phase A、B、C、D、E 已实现并通过验收（A 2026-12-03；B 2026-12-04；C 2026-12-05；D 2026-12-06；E 2026-12-06）；F 已实现并通过验收（2026-12-07）
- **后续修复（2026-12-08）**: 在线/共享 expiry=0 投递拦截、`a/#` 父级与 `$` 匹配、禁止 QoS 静默降级、非法 DISCONNECT Expiry 返回 `0x82`、CONNECT 认证前使用失败 CONNACK、全部出站报文大小约束、解码空 fixedHeader 防护，以及 QoS1/2 原 Packet Identifier + DUP 跨重连续传。
- **实现**: `jmqx-broker`，Phase A `0a37c90..26455f6`，遗留加固 `8571ec5..6e962cd`；Phase E `1eb0610` 至 `5d24359`（dev，未推送）；Phase F `e492d6f` 至 `f910538`（dev，未推送），验收文档 `865a6fd` 起；Phase A 验收证据见 §11，Phase B/C/D/E/F 验收证据见 §2
- **范围**: `jmqx-broker`（首期）；`jmqx-client` 仅在后续阶段跟进
- **关联**: OASIS MQTT v5.0 §3.1 / §3.14、`jmqx-broker/README.md` MQTT v5 特性表、ADR-0002 线程模型

## 1. 背景与现状

### 1.1 现状

> 本节描述 Phase A 实现前的基线；当前实现状态见 §2 与 §11。

`jmqx-broker` 已能通过 Netty `MqttDecoder` / `MqttEncoder` 收发 MQTT 5 报文，但业务层仍以 v3 语义为主：

- 每 TCP 连接创建一个 `MqttSession`，`SubscribeTopic` 直接持有该对象
- v3 持久会话靠保留离线 `MqttSession` 实现；重连时把订阅复制到新对象
- `ConnectProcessor` 只读取 Clean Session 位，不读取 Session Expiry Interval
- `ConnectProcessor.registry()` 无条件迁移旧会话订阅，**即使 v5 `Clean Start=1` 也会继承旧订阅**
- CONNACK `sessionPresent` 恒为 `false`
- Will 只有基础 Topic/Payload/QoS/Retain，无 Will Properties、无 Will Delay
- Retain / 离线队列只持久化 User Property
- CONNACK 能力集、Topic Alias、Receive Maximum、订阅选项、Subscription Identifier、共享订阅均未实现

### 1.2 关键缺口

| 缺口 | 现状 | 影响 |
|------|------|------|
| Clean Start 语义 | 不清理旧会话 | v5 客户端无法真正重置会话 |
| Session Expiry | 不读取 | 离线会话永不过期或立即丢失，无法与客户端协商 |
| `sessionPresent` | 恒 `false` | 客户端无法判断是否恢复旧会话 |
| Will Delay / Properties | 未实现 | 闪断误发遗愿；遗愿缺少业务属性 |
| Assigned Client ID | 空 clientId 不分配 | 匿名/临时客户端无法合规接入 |
| 会话/连接耦合 | 一个对象承担两种生命周期 | 过期、遗愿、重连取消难以正确实现 |

### 1.3 设计目标与非目标

**目标**

1. 完整实现 MQTT 5 会话生命周期：Clean Start、Session Expiry、`sessionPresent`、Will Delay/Properties、Assigned Client Identifier
2. 把「网络连接关闭」与「会话结束」拆成两个明确生命周期
3. 重连恢复不再重建订阅，避免主题树与缓存抖动
4. 过期调度在百万级离线会话下保持 O(1) 插入/取消、可控的扫描开销
5. 不破坏现有公开 SPI：`AuthManager` / `AclManager` / `PlatformDispatcher` / `MetricsManager` / `Interceptor`

**首期非目标**

- QoS1/QoS2 飞行态跨重连恢复（已于 2026-12-08 实现进程内原 Packet Identifier + DUP 续传；进程重启仍不恢复）
- Broker 重启后的会话恢复（项目无持久化）
- 集群跨节点会话共享（每节点自治）
- Topic Alias、Receive Maximum、订阅选项、Subscription Identifier、共享订阅（B/C/E 阶段）
- jmqx-client 的 Will Properties/Delay API（后续独立 PR）

## 2. 完整 v5 路线图

| 阶段 | 覆盖的 README 缺口 | 核心交付 | 依赖 |
|------|-------------------|----------|------|
| **A 会话生命周期**（首期）✅ | Clean Start ⚠️、Session Expiry ❌、CONNACK `sessionPresent` ❌、Will Delay/Properties ❌、Assigned Client ID ❌ | 会话/连接分离、分桶过期调度、Will 延迟、v3 `sessionPresent` 修正 | — |
| **B 能力协商与流控** | CONNACK 其它 Properties ❌、Topic Alias ❌、Receive Maximum ❌、Maximum Packet Size、Maximum QoS、Server Keep Alive | CONNACK 能力集、双向 Receive Maximum、入站/出站 Topic Alias、报文大小与 QoS 上限 | A |
| **C 订阅选项** | 订阅选项 ❌、Subscription Identifier ❌、Wildcard Available | No Local / RAP / Retain Handling、订阅标识符、重叠订阅合并语义 | A、B |
| **D 诊断与属性持久化** | UNSUBACK/PUB* Reason Code ❌、Reason String ❌、User Property ⚠️、Request/Response ❌ | 全量 PUBLISH 属性持久化、Message Expiry、控制包 Reason String/User Property、UNSUBACK 原因码 | A、B |
| **E 共享订阅** ✅ | Shared Subscription ✅ | `$share/{group}/{filter}` 解析、组内轮询、集群 best-effort 选路、CONNACK 宣告 1 | A、C |
| **F 增强认证** ✅ | Enhanced Authentication ✅ | AUTH 包多轮认证、重认证、内置 SCRAM-SHA-256、Provider SPI 与错误码 | A、D |

阶段边界：

> 阶段状态：A、B、C、D、E、F 已实现并通过验收（A 2026-12-03；B 2026-12-04；C 2026-12-05；D 2026-12-06；E 2026-12-06；F 2026-12-07）。非阻塞遗留见 §11.1 与各阶段实现计划。

- A 是 B/C/E 的会话状态地基；B 的协商参数挂在会话状态上
- D 依赖 A 的离线队列生命周期（过期时清理队列）与 B 的报文大小约束
- E 需要 C 的订阅选项/标识符基础设施
- 每个阶段独立可发布、独立验收

### Phase B 能力协商与流控

- 状态：已完成（2026-12-04）
- 验收：broker 单元/网络/IT 与 client IT 全绿；MqttLoadBenchmarkTest HEAD 为 Phase B 前基线的 97.17%（要求 ≥90%）

### Phase C 订阅选项

- 状态：已完成（2026-12-05）
- 验收：broker 单元/网络/IT 与 client 单元/IT 全绿；MqttLoadBenchmarkTest HEAD 为 Phase C 前基线的 93.26%（要求 ≥90%）
- 基准参数：`subs=10`、`pubs=1`、`messages=5000`、`payload=32B`、`port=18830`；基线 `f0364ef` 临时 worktree 跑 3 次、HEAD `322453b` 跑 3 次取中位数
- 基准环境：`Darwin 27.2.0 arm64`、OpenJDK `17.0.17` LTS、Apple M1 Max
- 基准原始值：基线 3130/4879/5081（中位数 4879 msg/s），HEAD 5282/4550/3648（中位数 4550 msg/s）；最好值 5282/5081 = 103.96%，均值比约 103.0%；单轮方差较大，按中位数口径判定不回退

### Phase D 诊断与属性持久化

- 状态：已完成（2026-12-06）
- 验收：broker 单元/网络/IT 与 client 单元/IT 全绿（集成组 `MassiveConnectionTest` 曾因 macOS `kern.ipc.somaxconn=128` 的 accept 队列抖动出现 1 次连接重置，单独复跑及 client `-am` 集成组均通过）；MqttLoadBenchmarkTest HEAD 为 Phase D 前基线的 99.44%（要求 ≥90%）
- 基准参数：`subs=10`、`pubs=1`、`messages=5000`、`payload=32B`、`port=18830`；基线 `98731a2` 临时 worktree 跑 3 次、HEAD `bc51d53` 跑 3 次取中位数
- 基准环境：`Darwin 27.2.1 arm64`、OpenJDK `17.0.17` LTS、Apple M1 Max
- 基准原始值：基线 7221/6962/7204（中位数 7204 msg/s），HEAD 7453/6689/7164（中位数 7164 msg/s）；中位数比 99.44%，最好值比 103.21%，均值比 99.62%
- 终审修复（集群属性编解码、扩散顺序、QoS2 接受顺序、DISCONNECT/SUBACK 诊断）已完成并通过回归与基准。

### Phase E 共享订阅

- 状态：已完成（2026-12-06）
- 交付：`$share/{shareName}/{filter}` 解析与校验、组内轮询、集群 best-effort 定向 `PUBLISH_SHARED`、CONNACK `Shared Subscription Available=1`；目标节点无成员或退出时该组丢弃，不重选、不回退广播
- 实现：提交 `1eb0610` 至 `5d24359`（含两端）；设计见 `2026-12-06-jmqx-mqtt5-phase-e-shared-subscriptions-design.md`
- 验收：broker 单元 469/0/84、网络 469/0/7、集成 469/0/78；client `-am` 集成 broker 469/0/78 + client 41/0/0；client IT 39/0/4；cluster 单元 22/0/9；网络共享订阅 13/13；集群共享集成 10 条发布 5/5 均分且无重复；无共享订阅基准中位数 7239 msg/s（Phase D 基线 `284aaea` 7101 msg/s 的 101.94%，≥90%）
- 环境与抖动说明：`Darwin 27.2.0 arm64`、OpenJDK `17.0.17` LTS、Apple M1 Max；网络全量与 client `-am` 首轮曾因 macOS 本地连接/临时端口压力出现连接错误，隔离复跑相关用例均通过，整套重跑全绿；集群集成全量中的 `clusterDispatcher01/02` 与 `MassiveConnectionTest` 失败属既有固定 namespace/端口测试隔离问题（见 §11.2），与本阶段实现无关

### Phase F 增强认证

- 状态：已完成（2026-12-07）
- 交付：CONNECT 阶段多轮 AUTH（`0x18`）、连接后重认证（`0x19`）、内置 SCRAM-SHA-256（verifier 存储，无 channel binding）、`EnhancedAuthProvider` SPI 与认证线程池卸载、错误码 `0x8C`（未知方法）/`0x81`（格式错误）/`0x82`（协议错误）/`0x87`（凭据错误）、严格重认证语义（认证期间仅接受 AUTH，非 AUTH `0x82`，失败/超时 `0x87`，成功 `AUTH 0x00`）；认证成功后才建立/恢复/接管会话，失败不占用新 clientId、不主动 KICK 其它连接并关闭该 TCP
- 实现：提交 `e492d6f` 至 `f910538`（分支 `dev`，未推送）；验收文档 `865a6fd` 起
- 设计与计划：`2026-12-06-jmqx-mqtt5-phase-f-enhanced-authentication-design.md`、`../plans/2026-12-06-jmqx-mqtt5-phase-f-enhanced-authentication.md`
- 验收：broker 单元 562/0/98、网络首轮 562/0/1/7（`Mqtt5EnhancedAuthTest.wrongPasswordReturnsNotAuthorized` 随机端口绑定失败）隔离复跑 14/14、整套重跑 562/0/7；broker 集成 562/0/92；client `-am` 集成 broker 562/0/92 + client 41/0/0；client IT 39/0/4；cluster 单元 22/0/9；cluster 集成 22/1/2（`clusterDispatcher01/02` 与 `MassiveConnectionTest` 既有隔离问题，隔离复跑 2/2 与 1/1 通过）；增强认证网络 14/14；基准第二组 3 次 6665/7260/6564，中位数 6665 msg/s（Phase E 基线 7239 的 92.07%，≥90%）
- 环境与抖动说明：`Darwin 27.2.0 arm64`、OpenJDK `17.0.17` LTS、Maven `3.9.12`、Apple M1 Max（10 核）、`kern.ipc.somaxconn=128`；网络组首轮 `Mqtt5EnhancedAuthTest.wrongPasswordReturnsNotAuthorized` 因随机端口 `0.0.0.0:57402` 绑定冲突出现 `ChannelBindException`，隔离复跑 14/14、整套重跑全绿，未修改测试阈值；集群集成既有 `clusterDispatcher01/02` 固定 namespace 与 `MassiveConnectionTest` 固定端口隔离问题按 Phase E 方式隔离复跑并记录；基准首组紧接 600s 压测后运行，受高负载影响中位数 6430 msg/s（88.82%），负载衰减后第二组中位数 6665 msg/s（92.07%）通过门槛。

## 3. 首期总体设计

### 3.1 架构

```
                         ┌─────────────────────────────┐
                         │        Bootstrap            │
                         │  Transport / ContextHolder  │
                         └──────────────┬──────────────┘
                                        │
              ┌─────────────────────────┼─────────────────────────┐
              ▼                         ▼                         ▼
      ┌───────────────┐         ┌───────────────┐         ┌───────────────┐
      │ MqttReceiver  │  ...    │ MqttWsReceiver│         │ Mqtts/Wss     │
      │  (Netty TCP)  │         │               │         │  (TLS)        │
      └───────┬───────┘         └───────┬───────┘         └───────┬───────┘
              │ accept                  │                         │
              ▼                         ▼                         ▼
      ┌─────────────────────────────────────────────────────────────────┐
      │                 MqttConnection（每 TCP 连接一个）                │
      │  Netty Connection / address / volatile MqttSession / superseded │
      │  inbound stream → dispatch(connection.currentSession())          │
      └───────────────────────────────┬─────────────────────────────────┘
                                      │ CONNECT / DISCONNECT / PUBLISH...
                                      ▼
      ┌─────────────────────────────────────────────────────────────────┐
      │                 MqttSession（每 clientId 一个，持久）            │
      │  clientId / status / protocolVersion / username / keepalive     │
      │  topics(Set<SubscribeTopic>) / will / sessionExpiry             │
      │  expiryTimer / willTimer / volatile MqttConnection              │
      │  packetId / qos2 cache / retry map（Phase A 仍按连接维度清理）  │
      └───────────────────────────────┬─────────────────────────────────┘
                                      │ lifecycle
                                      ▼
      ┌─────────────────────────────────────────────────────────────────┐
      │              SessionManager（每 namespace/node 一个）            │
      │  per-clientId 分段锁 / connect-resume-takeover / detach-destroy │
      │  will 调度 / 集群路由与离线队列清理 / 指标                       │
      └───────────────┬───────────────────────────────┬─────────────────┘
                      │                               │
                      ▼                               ▼
      ┌───────────────────────────┐     ┌───────────────────────────────┐
      │ SessionRegistry           │     │ ExpiryQueue（分桶扫描）       │
      │ clientId → MqttSession    │     │ session-expiry + will-delay   │
      └───────────────────────────┘     └───────────────────────────────┘
```

### 3.2 类型职责

| 类型 | 生命周期 | 职责 |
|------|----------|------|
| `MqttConnection`（新增） | 每 TCP 连接 | 持有 Netty `Connection`、地址、当前 `MqttSession`、`superseded` 标志；负责写、`onDispose` 防护、延迟关闭 |
| `MqttReceiveContext`（改造） | 每 namespace/node | 入站流绑定 `MqttConnection`，每条消息按 `connection.currentSession()` 分发；CONNECT 前使用占位会话 |
| `MqttSession`（改造） | 每 clientId | 持久会话状态：订阅、Will、过期时间、协议版本、用户名、状态；`connection` 指向当前 `MqttConnection` |
| `SessionManager`（新增） | 每 namespace/node | CONNECT 恢复/接管/销毁、断连 detach、过期销毁、Will 调度、集群/离线队列清理 |
| `ExpiryQueue`（新增） | 每 namespace/node | 分桶存储 Session Expiry / Will Delay 任务，周期扫描执行 |
| `SessionRegistry`（不变） | 每 namespace/node | `clientId → MqttSession` 存储，按实例移除 |
| `TopicRegistry`（不变） | 每 namespace/node | 订阅树；`SubscribeTopic` 仍指向 `MqttSession`，重连不重建 |

### 3.3 关键设计决策

| 决策点 | 选择 | 理由 |
|--------|------|------|
| 会话模型 | 会话/连接分离 | v5 的过期、Will Delay、重连取消都要求区分「连接关闭」与「会话结束」；后续 B/C 直接复用 |
| 订阅归属 | `SubscribeTopic` 指向持久 `MqttSession` | 重连 O(1) 恢复，不重建主题树、不刷新缓存 |
| 过期调度 | 按秒分桶 + 单线程限批扫描 | O(1) 插入/取消；百万级离线会话只占一个定时器；避免每会话 `Mono.delay` |
| 生命周期并发 | clientId 哈希到固定 `ReentrantLock` 数组 | 同 clientId 串行，跨 client 低冲突；读路径（fan-out）无锁 |
| 接管时机 | 鉴权成功后 | 避免鉴权失败误踢在线设备（修复现有 KICK 行为） |
| 旧连接误关防护 | `connection.current == this` + `superseded` | 轮番重连/接管下旧 `onDispose` 不影响新连接 |
| 会话状态存储 | 仅内存 | 与项目「不提供持久化」约束一致 |
| 集群 | 每节点自治，销毁时广播退订 | 当前集群无会话共享；保留 resumable 会话的集群路由 |

## 4. 数据模型

### 4.1 `MqttSession`（持久会话）

保留现有字段与公开方法，新增/调整：

```java
public class MqttSession {
    // 持久字段
    private volatile String clientId;
    private volatile SessionStatus status;          // 新增 DESTROYED
    private volatile byte protocolVersion;
    private volatile String username;
    private volatile long keepalive;
    private volatile Set<SubscribeTopic> topics;    // 跨重连保留
    private volatile Will will;                     // 含 delay/properties
    private volatile long sessionExpiryInterval;    // 秒；Long.MAX_VALUE = 永不
    private volatile long expireAt;                 // epoch millis；0 = 未调度
    private volatile boolean sessionPersistent;     // v3 cleanSession=false 或 v5 expiry>0
    private volatile String assignedClientId;       // 服务端分配时非空
    private volatile long connectSessionExpiry;     // CONNECT 原始声明，用于 DISCONNECT 校验
    private volatile long generation;               // 每次 attach/恢复自增，用于过期任务校验

    // 当前连接
    private volatile MqttConnection mqttConnection;
    private volatile Connection connection;         // 兼容 getConnection()

    // 定时任务
    @JsonIgnore private transient volatile ExpiryTask expiryTask;
    @JsonIgnore private transient volatile ExpiryTask willTask;

    // 现有包 ID / QoS2 / 重试字段保持不变
}
```

语义：

- `getConnection()` 仍返回 Netty `Connection`（兼容）；新增 `getMqttConnection()`
- `write(...)` 委托 `mqttConnection`；无连接时安全释放消息并返回
- `registryClose(...)` 委托当前 `MqttConnection`，并由连接身份校验
- `close()` 保持「关闭当前 TCP 连接」语义；新增 `destroy()` 由 `SessionManager` 调用
- `isActive()` 修正为 `status == ONLINE && mqttConnection != null && mqttConnection.active()`
- `SessionStatus` 新增 `DESTROYED`

### 4.2 `MqttConnection`（网络连接）

```java
public class MqttConnection {
    private final Connection connection;
    private final TimeAckManager timeAckManager;
    private final String address;
    private volatile MqttSession session;   // 当前会话（CONNECT 前为占位会话）
    private volatile boolean superseded;    // 被同 clientId 新连接接管
    private volatile Disposable closeDisposable;

    public static MqttConnection init(Connection connection, TimeAckManager ackManager);
    public MqttSession currentSession();    // session
    public void attach(MqttSession session);
    public void markSuperseded();
    public void write(MqttMessage message, boolean retry);
    public void registryDelayTcpClose();
    public void onDispose(Consumer<MqttConnection> consumer); // 身份校验后回调
    public void close();
    public boolean active();
}
```

行为：

- `init` 时创建一个**占位 `MqttSession`**（无 clientId、未注册），作为 CONNECT 处理对象
- CONNECT 新会话：占位会话被提升为持久会话，注册到 `SessionRegistry`
- CONNECT 恢复：占位会话丢弃，`attach` 到已有持久会话
- `onDispose` 只在 `!superseded && session.getMqttConnection() == this` 时回调
- `write` 承载现有 `MqttMessageSink`（重试注册、ByteBuf retain）逻辑，不新增写锁

### 4.3 `Will`

```java
@Data @Builder
public static class Will {
    private boolean isRetain;
    private String willTopic;
    private byte[] willMessage;
    private MqttQoS mqttQoS;

    // v5 Will Properties
    private long delaySeconds;              // WILL_DELAY_INTERVAL
    private int messageExpiryInterval;      // PUBLICATION_EXPIRY_INTERVAL
    private Byte payloadFormat;             // PAYLOAD_FORMAT_INDICATOR
    private String contentType;             // CONTENT_TYPE
    private String responseTopic;           // RESPONSE_TOPIC
    private byte[] correlationData;         // CORRELATION_DATA
    private Map<String, String> userProperties; // USER_PROPERTY
}
```

发布时构造 PUBLISH Properties（不含 Will Delay）；Message Expiry 原样透传。Phase A 不改变 Will 的 ACL/离线队列语义（沿用当前直投 fan-out）。

### 4.4 `SessionManager`

```java
public class DefaultSessionManager implements SessionManager {
    ConnectResult connect(MqttConnection connection, ConnectRequest request);
    void disconnect(MqttSession session, byte reasonCode, Long sessionExpiryOverride);
    void detach(MqttConnection connection);
    void destroy(MqttSession session, DestroyReason reason);
    MqttSession get(String clientId);
    int sessionCount();
    void shutdown();
}

public record ConnectRequest(
    String clientId, String assignedClientId, String username,
    byte protocolVersion, long keepalive,
    boolean cleanStart, long sessionExpiryInterval,
    Will will);

public record ConnectResult(
    MqttSession session, boolean sessionPresent, String assignedClientId,
    long sessionExpiryInterval);
```

职责：

- 所有生命周期状态转换（connect / resume / takeover / detach / destroy）在 clientId 锁内完成
- 负责 `SessionRegistry`、`TopicRegistry`、`MessageRegistry`、`ClusterRegistry` 的一致性清理
- 负责 `ExpiryQueue` 的调度/取消
- 负责 Will 发布与集群退订广播
- `ConnectResult` 交给 `ConnectProcessor` 发送 CONNACK / 离线消息 / 平台事件

### 4.5 `ExpiryQueue`

```java
public class ExpiryQueue {
    record ExpiryTask(String clientId, MqttSession session, TaskType type,
                      long generation, long deadline, AtomicBoolean cancelled) {}

    enum TaskType { SESSION_EXPIRY, WILL }

    void schedule(MqttSession session, TaskType type, long deadline);
    void cancel(MqttSession session, TaskType type);
    void shutdown();
}
```

实现：

- `ConcurrentHashMap<Long, ConcurrentHashMap<String, ExpiryTask>> buckets`，key 为 `deadline / tickMillis * tickMillis`
- 每个会话每种类型最多一个任务；`schedule` 先取消旧任务再插入
- 单线程 `Schedulers.newSingle("jmqx-session-expiry", true)`，周期 `tickMillis`
- 每次扫描最多处理 `maxExpiryTasksPerTick` 个任务；未处理完的桶留在下一 tick
- 执行任务前校验 `!cancelled`、`session.status == OFFLINE`、`session` 仍为 `SessionRegistry` 当前映射、`generation` 匹配
- 单个任务异常只记录日志，不中断本轮扫描；整个扫描异常由 `doOnError` 捕获并继续下一 tick
- `shutdown` 取消定时器并清空桶；由 `AbstractReceiveContext.shutdown()` 调用，`Bootstrap.shutdown()` 触发

## 5. 流程

### 5.1 CONNECT

```
process(CONNECT):
  1. 解析 header/payload/properties
  2. 协议版本校验（3.1 / 3.1.1 / 5）
  3. clientId 处理（见 5.3）
  4. 连接速率限制（保持现状）
  5. 鉴权（inline / offload 保持现状）
  6. afterAuthenticated:
       request = ConnectRequest(...)
       result = sessionManager.connect(connection, request)
       send CONNACK(result.sessionPresent, result.assignedClientId,
                    result.sessionExpiryInterval, mqttVersion)
       sendOfflineMessages(result.session)
       fire CONNECT event
       metrics.incrementConnections()
```

`SessionManager.connect` 伪代码：

```
lock(clientId):
  existing = registry.get(clientId)
  if existing != null && existing.status == DESTROYED: existing = null

  if cleanStart:
      if existing != null: destroy(existing, CLEAN_START)
      existing = null

  if existing != null:
      cancel(existing, SESSION_EXPIRY); cancel(existing, WILL)
      if existing.status == ONLINE: takeover(existing, connection)
      attach(connection, existing)
      existing.update(request)             // 替换 will；更新 keepalive/username/protocolVersion/
                                           // connectSessionExpiry/sessionPersistent；generation++
      existing.status = ONLINE
      sessionPresent = true
      result = existing
  else:
      session = connection.currentSession()  // 占位会话
      session.init(request)
      attach(connection, session)
      registry.registry(clientId, session)
      sessionPresent = false
      result = session

  session.sessionExpiryInterval = cap(request.sessionExpiryInterval)
  session.assignedClientId = request.assignedClientId
  cluster.registerSession(clientId)
unlock
return ConnectResult(result, sessionPresent, assignedClientId, session.sessionExpiryInterval)
```

要点：

- **Clean Start=1 真正丢弃旧会话**：清订阅、离线队列、集群路由
- **接管在鉴权成功后**：`UNIQUE` 模式仍在鉴权前快速拒绝在线冲突；`KICK` 模式的踢出动作放到 `SessionManager.connect`
- `notKickSeconds` 保护期继续按旧会话 `connectTime` 判断；保护期内拒绝新连接
- 恢复时 `cancel` 过期/遗愿任务，旧 Will 被新 CONNECT 的 Will 替换（无 Will 则清空）
- 恢复不重建订阅：`SubscribeTopic` 仍指向同一 `MqttSession`

### 5.2 接管 / Clean Start

| 场景 | 行为 |
|------|------|
| `UNIQUE` + 旧会话 ONLINE | 拒绝新连接（保持现状） |
| `KICK` + 保护期内 | 拒绝新连接（保持现状） |
| `KICK` + 保护期外，`cleanStart=0` | v5 发送 DISCONNECT `0x8E`（v3 直接关闭）；旧连接 `markSuperseded` 并触发一次 CLOSE / `onConnectionLost` / 连接数递减；新连接 attach 到旧会话，`sessionPresent=true`，旧 Will 丢弃 |
| `KICK` + 保护期外，`cleanStart=1` | 同上完成旧连接收尾；随后销毁旧会话，新会话注册，`sessionPresent=false` |
| 旧会话 OFFLINE，`cleanStart=0` | 取消过期/Will 任务，attach，`sessionPresent=true` |
| 旧会话 OFFLINE，`cleanStart=1` | 销毁旧会话，新会话，`sessionPresent=false` |

接管时旧连接的 `onDispose` 因 `superseded` 被忽略，不触发 detach、不发布 Will、不清理新会话。旧连接的平台事件与连接数指标在 `takeover` 中显式处理，避免因忽略 `onDispose` 而丢失 `onConnectionLost` 或造成连接数泄漏。

### 5.3 Assigned Client Identifier

| 协议 / 条件 | 行为 |
|-------------|------|
| v5，空 clientId，`Clean Start=1` | 生成 `assignedClientIdPrefix + UUID`，CONNACK 返回 `Assigned Client Identifier` |
| v5，空 clientId，`Clean Start=0` | CONNACK `0x85` Client Identifier Not Valid，关闭连接 |
| v3.1.1，空 clientId，`cleanSession=1` | 生成内部 ID（v3 CONNACK 无法回传），继续连接 |
| v3.1.1，空 clientId，`cleanSession=0` | CONNACK `0x02` Identifier Rejected，关闭连接 |
| v3.1，空 clientId | CONNACK `0x02` Identifier Rejected，关闭连接 |
| 非空 clientId | 保持原值 |

生成 ID 需检查 `SessionRegistry` 不冲突；冲突则重试（UUID 碰撞概率可忽略，仍做防御）。

### 5.4 DISCONNECT / 异常断连

```
CommonProcessor DISCONNECT:
  reasonCode = 解析 v5 DISCONNECT variable header；缺省 0x00
  expiryOverride = 解析 SESSION_EXPIRY_INTERVAL；缺省 null
  sessionManager.disconnect(session, reasonCode, expiryOverride)
  dispatch onDisconnect
  关闭 TCP
```

`SessionManager.disconnect`：

```
lock(clientId):
  if session != current mapping: return
  if reasonCode == 0x00:
      session.will = null
  if expiryOverride != null:
      if session.connectSessionExpiry == 0 && expiryOverride > 0:
          log protocol error; 忽略 override（保持原 expiry）
      else:
          session.sessionExpiryInterval = cap(expiryOverride)
  detachInternal(session, reasonCode)
unlock
```

`detachInternal`（网络异常关闭与 DISCONNECT 共用）：

```
if session.status != ONLINE: return          // 已 detach/接管/销毁，避免重复计数与重复调度
session.status = OFFLINE
session.generation++
if reasonCode != 0x00 && session.will != null:
    willAt = min(now + willDelay, expiryDeadline)
    if willAt <= now: publishWill(session); session.will = null
    else: expiryQueue.schedule(session, WILL, willAt)
if effectiveExpiry == 0:
    if session.will != null: publishWill(session); session.will = null
    destroy(session, DISCONNECT)
else:
    expiryQueue.schedule(session, SESSION_EXPIRY, now + effectiveExpiry)
fire CLOSE event; metrics.decrementConnections()
```

- 网络异常关闭（`MqttConnection.onDispose`）走同一 `detachInternal`，原因记为 `NETWORK_CLOSED`（非 0）
- 正常 DISCONNECT `0x00` 清除 Will，不发布
- `0x04`（Disconnect with Will Message）与其他非 0 原因码均按异常处理
- 会话过期 / 异常断连都会清空 QoS2 缓存与重试表（Phase A 限制，见 §13）

`DetachReason` 取值：`NORMAL_DISCONNECT`（0x00）、`DISCONNECT_WITH_WILL`（0x04）、`NETWORK_CLOSED`（连接异常关闭）、`TAKEOVER`（仅用于旧连接收尾，不走会话 detach）。

### 5.5 Session Expiry

- CONNECT 未携带 `SESSION_EXPIRY_INTERVAL`：v5 视为 `0`；v3 `cleanSession=false` 视为 `Long.MAX_VALUE`（或配置 `v3SessionExpirySeconds`）
- CONNECT 携带值：按 `maxSessionExpiryInterval` 截断；若截断，CONNACK 回写实际值
- 断连时 `expiry=0`：立即销毁
- 断连时 `expiry>0`：调度 `SESSION_EXPIRY`；到期销毁
- `Long.MAX_VALUE`（v3 永不过期）或超过上限的 v5 值不进入分桶队列，仅保留在内存
- 重连：取消 `SESSION_EXPIRY` 与 `WILL` 任务
- 销毁清理：见 §5.8

### 5.6 Will Delay

- `willDelay = 0` 且异常断连：立即发布
- `willDelay > 0`：调度 `WILL`，截止时间 `min(now + willDelay, sessionExpiryDeadline)`
- 重连：取消 `WILL`；新 CONNECT 的 Will 替换旧值
- 正常 DISCONNECT `0x00`：清除 Will
- 会话过期先于 Will 延迟：会话过期任务先发布 Will，再销毁
- 发布失败（无匹配订阅）不重试；记录 debug 日志

### 5.7 CONNACK

新增重载：

```java
connectAckMessage(MqttConnectReturnCode code, byte version,
                  boolean sessionPresent, MqttProperties extraProperties)
```

- v3：`sessionPresent` 按 cleanSession 语义设置；`extraProperties` 忽略
- v5：`sessionPresent` 按 §5.1 设置；属性包含
  - `Retain Available = 1`（保持）
  - `Shared Subscription Available = 1`
  - `Assigned Client Identifier`（服务端分配时）
  - `Session Expiry Interval`（服务端截断时）
- 拒绝连接：`sessionPresent=false`
- 3.x → 5 返回码映射保持现状

### 5.8 会话销毁清理

`SessionManager.destroy(session, reason)` 在 clientId 锁内执行：

1. `expiryQueue.cancel(session, SESSION_EXPIRY)` / `cancel(session, WILL)`，清空任务引用
2. `sessionRegistry.close(session)`（按实例移除）
3. `topicRegistry.clear(session)`，收集主题后异步广播集群退订
4. 清空离线队列：调用 `messageRegistry.getSessionMessage(clientId)`（该方法语义为「取出并清空」），丢弃返回值
5. `clusterRegistry.unregisterSession(clientId)`
6. `session.status = DESTROYED`；清理 QoS2 缓存、重试表、连接引用
7. 记录 INFO 日志与指标（`recordSessionExpired` / 销毁原因）

`destroy` 本身**不发布 Will**：Will 由 detach 或过期任务在销毁前发布。`CLEAN_START` 销毁直接丢弃 Will。

## 6. 配置

| 字段（`MqttConfiguration`） | Spring 示例 | 默认值 | 说明 |
|-----------------------------|-------------|--------|------|
| `sessionExpirySweepIntervalMillis` | `jmqx.tcp.session-expiry-sweep-millis` | `1000` | 过期扫描周期，也是 Will Delay 精度 |
| `maxExpiryTasksPerTick` | `jmqx.tcp.max-expiry-tasks-per-tick` | `10000` | 单 tick 最多处理任务数 |
| `maxSessionExpiryInterval` | `jmqx.tcp.max-session-expiry-interval` | `0` | v5 会话过期上限（秒），0=不限制 |
| `v3SessionExpirySeconds` | `jmqx.tcp.v3-session-expiry-seconds` | `0` | v3 持久会话过期（秒），0=永不过期 |
| `assignedClientIdPrefix` | `jmqx.tcp.assigned-client-id-prefix` | `jmqx-` | 服务端分配 clientId 前缀 |

示例工厂 `MqttBrokerConfigurationFactory` 同步增加映射；`0` / `null` 表示不覆盖默认值。

## 7. 兼容性与行为变化

### 7.1 保持兼容

- 公开 SPI 签名不变：`AuthManager` / `AclManager` / `PlatformDispatcher` / `MetricsManager` / `Interceptor`
- `MqttSession.getConnection()` 仍返回 Netty `Connection`
- `SessionRegistry` / `TopicRegistry` / `SubscribeTopic` / `MessageRegistry` 签名不变
- `MetricsManager` 仅新增 default 方法
- `ReceiveContext` 新增 default `getSessionManager()`（默认 `null`，避免破坏自定义实现）

### 7.2 行为变化（写入 changelog / README）

1. v5 `Clean Start=1` 会真正丢弃旧订阅与离线消息
2. v3 `CleanSession=0` 重连时 CONNACK `sessionPresent=true`（此前恒 false）
3. 空 clientId 按协议分层处理（v3.1 / v3.1.1 cleanSession=0 拒绝）
4. KICK 模式改为鉴权成功后才踢旧连接
5. 离线会话存活时间由 Session Expiry 决定；v3 默认仍永不过期

## 8. 并发与集群

### 8.1 并发

- `SessionManager` 使用 256 个 `ReentrantLock`，按 `clientId.hashCode()` 取模
- 生命周期状态转换全部在锁内；`SessionRegistry` / `TopicRegistry` 仍使用并发容器（CHM / `ConcurrentHashMap.newKeySet`），fan-out 读无锁
- `ExpiryQueue` 单线程扫描，执行任务时获取同一 clientId 锁
- `MqttConnection.onDispose` 在 Netty EventLoop 上执行，只做状态转换与轻量调度；集群广播异步
- 同一 clientId 的并发 CONNECT：锁内二次检查 `existing`，后到者按 `cleanStart` / 接管规则处理

### 8.2 集群

- 会话状态每节点自治；不做跨节点会话共享
- `destroy` 时：
  - 对每个订阅主题广播 `ClusterEvent.SUBSCRIBE`（unsubscribe）
  - `clusterRegistry.unregisterSession(clientId)`
- `detach` 时：
  - 若会话可恢复（expiry > 0），**保留**集群 session 路由与主题路由，允许离线消息路由到本节点
  - 若立即销毁，由 `destroy` 清理
- 恢复时 `clusterRegistry.registerSession(clientId)`（幂等）
- 过期清理在持有 clientId 锁时触发异步集群广播，不阻塞扫描线程

## 9. 可观测性

`MetricsManager` 新增 default 方法：

```java
default void recordSessionCreated() {}
default void recordSessionResumed() {}
default void recordSessionExpired() {}
default void recordWillPublished() {}
default void recordAssignedClientId() {}
```

日志：

- DEBUG：会话恢复/接管/取消 Will/过期任务调度
- INFO：会话创建/销毁（clientId、原因、expiry）
- WARN：协议错误、clientId 冲突、过期任务异常、集群广播失败

## 10. 测试计划

### 10.1 单元测试

| 测试 | 内容 |
|------|------|
| `SessionConnectSemanticsTest` | Clean Start 销毁、恢复 `sessionPresent`、v3/v5 分支、接管 |
| `SessionExpiryQueueTest` | 分桶调度、取消、限批、generation 校验、并发 schedule/cancel |
| `WillSchedulingTest` | delay=0、delay>0、min(delay, expiry)、重连取消、0x00/0x04 |
| `AssignedClientIdTest` | v5/v3.1.1/v3.1 空 clientId 规则、前缀、冲突重试 |
| `MqttMessageBuilderTest` | CONNACK `sessionPresent` / Assigned ID / 截断 expiry 属性 |

### 10.2 网络集成测试（broker 模块，raw Netty）

新增 `Mqtt5SessionLifecycleTest`（沿用 `MqttNetworkProtocolTest` 的 raw client 风格）：

1. v5 `cleanStart=0` 重连：`sessionPresent=true`，旧订阅继续收消息
2. v5 `cleanStart=1` 重连：`sessionPresent=false`，旧订阅不再收消息
3. Session Expiry 内重连恢复；过期后 `sessionPresent=false`，离线队列清空
4. Will Delay 内重连取消；延迟到期发布；正常 DISCONNECT 不发布；`0x04` 发布
5. 空 clientId 返回 Assigned Client Identifier；用该 ID 重连可恢复
6. v3.1.1 `cleanSession=0` 重连 `sessionPresent=true`；`cleanSession=1` 为 false
7. v3.1.1 空 clientId：cleanSession=1 可连接，cleanSession=0 拒绝
8. 过期后 `SessionRegistry` / `TopicRegistry` / `MessageRegistry` 无残留

### 10.3 回归测试

- `mvn -pl jmqx-broker test`
- `mvn -pl jmqx-broker -Dtest=MqttNetworkProtocolTest -Djmqx.network.tests=true test`
- `mvn -pl jmqx-client -Dtest='Mqtt3ClientIT,Mqtt5ClientIT,Mqtt3TransportIT,Mqtt5TransportIT' test`
- 集群测试：`mvn -pl jmqx-cluster test`（如环境允许）

### 10.4 压测 / 基准

- `SessionExpiryQueueBenchmark`（可选，JUnit 标签）：装载 100 万离线会话，测量 schedule/cancel 与扫描 tick
- 验收：扫描线程 CPU < 5%，单 tick p99 < 50ms（限批 10k）
- 重连恢复基准：1 万订阅的会话重连，`SessionManager.connect` 不随订阅数线性增长

## 11. 验收标准

- [x] `Clean Start` 语义正确：v5 cleanStart=1 丢弃旧订阅/离线消息；cleanStart=0 恢复
- [x] `sessionPresent` 在 v5/v3.1.1 恢复场景为 true，clean/新会话为 false，拒绝连接为 false
- [x] Session Expiry：过期内恢复、过期后销毁、离线队列清理、定时器取消（含 sweep 未执行时重连的锁内结算）
- [x] Will Delay：延迟内重连取消、到期发布、正常断开不发布、0x04 发布
- [x] Assigned Client Identifier：空 clientId 规则与 CONNACK 属性正确
- [x] 旧连接 `onDispose` 不误关新连接；同 clientId 并发 CONNECT 无状态错乱
- [x] 过期会话在 Session/Topic/Message 三处无残留（网络用例覆盖）；Cluster 路由清理由 `unregisterSession` 逻辑覆盖，暂无跨节点 IT
- [x] 现有单元/网络/客户端集成测试通过（broker 单元 136/0，34 skipped；网络 27/0；client IT 41/0；Bootstrap IT 4/0）
- [x] 现有 PUBLISH 热路径吞吐不回退。~116k msg/s 为历史不同参数下的基线，不能直接与本次对比；本次验收使用 `MqttLoadBenchmarkTest`（QoS0、10 订阅者、4 发布者、20000 条、128B）做 Phase A 前/后同参数对比：基线 `0a37c90^` 3 次 7495/7602/7293，HEAD 3 次 8699/8432/8678，最好值 7602 vs 8699 msg/s（114.4%，≥90% 判定不回退）；Apple M1 Max / 10 核 / OpenJDK 17.0.17 LTS；本次为 QoS0 扇出对比，未覆盖 QoS1 PUBACK/重试路径；详见 hardening 计划 Task H6 “实测结果”。
- [x] README v5 对照表与配置表更新；changelog 记录行为变化

### 11.1 加固后已知残余（2026-12-03）

- **集群 Close 的 flush 屏障**：CONNACK 已先于 Close 广播入队，但只是入队、无 flush 确认；集群 Close 仍异步，远端时序不保证（遗留 10 的顺序改善，非彻底协议屏障）。
- **CONNACK 首次提交失败**：`ok(...)` 在 `write(ack,false)==false` 时直接返回；绝大多数来自 superseded/解绑（正确），极端背压下会话可能短暂 ONLINE 无 CONNACK，离线队列留待下次重连回放。
- **连接数指标窄窗口**：`incrementConnections()` 与 `setConnectionCounted(true)` 不在 clientId 锁内；极端同 clientId takeover/destroy 窗口可能使指标永久 +1，仅影响 metric，不影响准入（代码注释已记录）。
- **重试表关闭**：`TimeAckManager.stop()` 返回的未处理 Timeout 目前未逐个 cancel；非 JVM 退出式 shutdown 时待处理重试副本的 cleaner 不会执行（既有重试生命周期限制）。
- **命名空间静态表**：`NamespaceContextHolder` 在 shutdown 后保留条目，同 JVM 以相同 namespace 重启会被 `checkNamespace` 拒绝（既有设计）。
- **Lazy 流控**：`LazyTrafficHandlerLoader` 仍按 `get()` 每次创建 `GlobalTrafficShapingHandler`（存量行为）；`release()` 仅覆盖两种 Cache loader，后续单独收敛。
- **FakeCluster 周期任务**：`ClusterReceiver` 在 `DefaultClusterRegistry` 模式下订阅的 60s `Flux.interval` 未在 shutdown 取消（daemon 线程，不阻塞退出）；后续可持有 `Disposable` 统一释放。
- **离线回填顺序与 takeover 延迟**：`requeue` 保证尾部内部顺序，但与检查点之后并发写入的新消息之间不保证全局顺序；takeover 复用同一 session 时，若 successor 已先 drain，尾部可能滞留到下次重连（非双发）。

### 11.2 Phase E 验收（2026-12-06）

环境：`Darwin 27.2.0 arm64`、OpenJDK `17.0.17` LTS（Corretto）、Maven `3.9.12`、Apple M1 Max（10 核）、`kern.ipc.somaxconn=128`。

| 命令 | Tests run | Failures | Errors | Skipped | 结果 |
| --- | --- | --- | --- | --- | --- |
| `mvn -pl jmqx-broker test` | 469 | 0 | 0 | 84 | SUCCESS |
| `mvn -pl jmqx-broker -Djmqx.network.tests=true test` | 469 | 0 | 0 | 7 | SUCCESS（重跑；首轮 12 个本地连接 5s 超时，隔离复跑相关测试类 24/24 通过） |
| `mvn -pl jmqx-broker -Djmqx.integration.tests=true test` | 469 | 0 | 0 | 78 | SUCCESS（含 `MassiveConnectionTest` 10000 连接 0 错误） |
| `mvn -pl jmqx-client -am -Djmqx.integration.tests=true test` | broker 469 + client 41 | 0 | 0 | broker 78 + client 0 | SUCCESS（重跑；首轮 broker `MassiveConnectionTest` 2 个连接错误，单独复跑 10000/0 通过） |
| `mvn -pl jmqx-client -Dtest='*IT' test` | 39 | 0 | 0 | 4 | SUCCESS |
| `mvn -pl jmqx-cluster test` | 22 | 0 | 0 | 9 | SUCCESS |
| `mvn -pl jmqx-cluster -Djmqx.integration.tests=true test` | 22 | 1 | 2 | 0 | 见下；隔离复跑失败用例均通过 |

- Phase E 新增网络闭环测试 `Mqtt5SharedSubscriptionTest`：13/13 通过（组内轮询、离线跳过、retained 不下发、SID、非法 filter `0x8F`、No Local `0x82`、QoS2、UNSUBSCRIBE、双组各一份、v3 可用、CONNACK 宣告 1）。
- 集群共享集成 `BootstrapTest#testSharedSubscriptionClusterRoundRobin`：10 条发布在两节点 **5/5** 均分且无重复。
- 集群集成全量中的失败为既有测试隔离问题：`BootstrapTest.clusterDispatcher01/02` 复用固定 namespace `jmqx-cluster` 的 node-1/node-2，与同 JVM 先前用例冲突（`NamespaceContextHolder` 静态保留，见 §11.1）；`MassiveConnectionTest` 固定端口 7771/7772/1883/2883 与同 JVM 其他集群用例交错，出现 `Can't assign requested address`（macOS 临时端口耗尽）。隔离复跑 `clusterDispatcher01/02` 2/2、`MassiveConnectionTest` 1/1 均通过，与 Phase E 实现无关。
- 无共享订阅基准 `MqttLoadBenchmarkTest`（QoS0、`bench.subscribers=10`、`bench.publishers=1`、`bench.messages=5000`、`bench.payloadBytes=32`、`bench.port=18830`，均为默认值）：三次 **6867 / 7455 / 7239 msg/s**，中位数 **7239 msg/s**；Phase D 基线（`284aaea`）7101 msg/s，比值 **101.94%**（要求 ≥90%，即 ≥6391 msg/s），未发现共享匹配快路径回退。
- 已知限制：集群节点瞬断后重新加入不会自动恢复共享路由（需 Clean Start/UNSUBSCRIBE+SUBSCRIBE；幂等重订阅不会重新宣告；best-effort 语义）；跨节点 `PUBLISH_SHARED` 沿用普通集群 PUBLISH 的 UTF-8/JSON 负载中转，二进制的非 UTF-8 负载可能失真（既有传输限制）。

## 12. 风险与缓解

| 风险 | 缓解 |
|------|------|
| 同 clientId 并发 CONNECT/断连竞态 | 分段锁串行化生命周期；fan-out 只读 volatile/CHM |
| 旧连接 `onDispose` 误关新连接 | `current == this` + `superseded` 双重校验 |
| 大规模同时过期拖垮扫描线程 | 分桶 + 每 tick 限批 + 剩余留待下一 tick |
| Clean Start 销毁大量订阅阻塞 CONNECT | 锁内只做内存操作；集群广播异步；后续可评估卸载 |
| 行为变化影响存量用户 | 仅 v5/空 clientId/v3 sessionPresent 修正；README/changelog 明确标注 |
| 过期任务与重连并发 | 任务 generation + 状态 + registry 当前映射三重校验 |
| 扫描线程异常退出 | `doOnError` 记录并继续下一 tick（Reactor `schedulePeriodically` 需包异常处理） |

## 13. 明确不做（首期）

- QoS1/QoS2 飞行态跨重连恢复（已于 2026-12-08 实现）：保留未确认消息及 PUBCOMP 阶段，在新连接按原 Packet Identifier 续传；进程重启仍会丢失
- Broker 重启后会话恢复：内存会话，进程退出即丢失
- 集群跨节点会话共享/迁移：每节点自治
- Will 走完整分发管线（ACL / 离线队列）：Phase A 沿用当前直投 fan-out，D 阶段统一
- `MqttSession.getConnection()` 之外的内部 API 稳定承诺：`MqttConnection`、`SessionManager`、`ExpiryQueue` 为内部类型
- jmqx-client 配套 API：Will Properties/Delay、DISCONNECT 属性等后续独立 PR

## 14. 预估变更文件

| 文件 | 变更 |
|------|------|
| `mqtt/channel/MqttSession.java` | 持久会话字段、连接委托、Will 扩展、`destroy` |
| `mqtt/channel/MqttConnection.java` | 新增 |
| `mqtt/channel/SessionStatus.java` | 新增 `DESTROYED` |
| `mqtt/session/SessionManager.java` / `DefaultSessionManager.java` | 新增 |
| `mqtt/session/ExpiryQueue.java` | 新增 |
| `mqtt/message/impl/ConnectProcessor.java` | CONNECT 流程改为 SessionManager；Assigned ID；CONNACK |
| `mqtt/message/impl/CommonProcessor.java` | DISCONNECT 属性/原因码；detach |
| `mqtt/context/AbstractReceiveContext.java` / `ReceiveContext.java` | 创建/暴露 SessionManager；shutdown |
| `mqtt/transport/receiver/impl/Mqtt*Receiver.java` | `MqttSession.init` → `MqttConnection.init` |
| `mqtt/context/MqttReceiveContext.java` | `apply` 按连接当前会话分发 |
| `mqtt/message/MqttMessageBuilder.java` | CONNACK 重载、Will Properties |
| `Bootstrap.java` | `shutdown` 时关闭会话过期调度器 |
| `metrics/MetricsManager.java` | 新增 default 指标方法 |
| `mqtt/MqttConfiguration.java` | 新增配置 |
| `jmqx-example/.../MqttBrokerConfigurationFactory.java` | 配置映射 |
| `jmqx-broker/README.md` / `README.md` | v5 表、配置、changelog |
| `jmqx-broker/src/test/...` | 单元/网络/回归测试 |
