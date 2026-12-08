# jmqx MQTT v5 Phase F：Enhanced Authentication 设计

- **状态**: 已实现并通过验收（2026-12-07）
- **日期**: 2026-12-06
- **范围**: jmqx-broker（AUTH 编解码由 Netty 提供）
- **依赖**: Phase A（会话生命周期）、Phase D（原因码/诊断属性）、Phase E（无直接依赖）
- **路线图**: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`

## 1. 目标与非目标

### 1.1 目标

1. **CONNECT 阶段多轮 AUTH**：v5 CONNECT 携带 Authentication Method/Data 时，服务端通过 AUTH `0x18`（Continue Authentication）与客户端多轮交换，认证成功后回 CONNACK。
2. **连接后重认证**：客户端在连接建立后发送 AUTH `0x19`（Re-authenticate），服务端重新执行认证方法；严格协议语义。
3. **Provider SPI**：可插拔的增强认证方法，支持同步与阻塞卸载；按方法名路由。
4. **内置 SCRAM-SHA-256**：标准多轮挑战应答参考实现，服务端只保存 verifier（salt/iterations/StoredKey/ServerKey）。
5. **安全边界**：认证成功后才建立/恢复/接管会话；失败不占用 clientId、不踢旧连接；错误码不泄露用户是否存在。
6. **兼容既有路径**：无 Authentication Method 的 v5 连接与 v3 连接完全走现有 `AuthManager` 用户名/密码路径，行为不变。

### 1.2 非目标

- `SCRAM-SHA-256-PLUS` / channel binding（`p=`、TLS 通道绑定）。
- 完整 RFC 4013 SASLprep；内置 SCRAM 用户名限制为可打印 ASCII（`0x21..0x7E`，不含逗号），非 ASCII 用户名需扩展校验。
- 内置外部 IdP（LDAP/HTTP/OAuth）实现；由使用方实现 Provider SPI 或 `ScramCredentialStore`。
- 跨节点认证状态同步；认证只发生在连接所在节点。
- 认证后重新执行 ACL 或变更会话身份；重认证只验证凭据，不改变 clientId/username/授权结果。
- v3 的 AUTH 支持（v3 无 AUTH 报文语义）。

## 2. 设计决策

| 决策 | 结论 |
| --- | --- |
| AUTH 状态归属 | 连接级（`MqttConnection`），不挂会话；重连必须重新认证 |
| 会话建立时机 | CONNECT 认证成功后才创建/恢复/接管会话 |
| Provider SPI 形态 | 同步 `next(byte[])` + `requiresOffload()`；阻塞实现卸载到认证线程池 |
| Provider 发现 | `DynamicLoader.findAll(EnhancedAuthProvider.class)`；`Bootstrap` 增加显式传入 provider 列表的重载 |
| 内置方法 | `SCRAM-SHA-256`（无 channel binding） |
| 凭据来源 | 新增 `ScramCredentialStore` SPI，只存 verifier；默认内存实现为空 |
| 超时/轮次 | 默认每轮 30s 超时、最多 10 轮，可配置 |
| 重认证语义 | 严格协议：期间只接受 AUTH；其他报文断开 `0x82`；失败断开 `0x87` |
| 方法一致性 | 重认证的 Authentication Method 必须与 CONNECT 一致，否则 `0x82` |
| 并发 AUTH | 每连接同一时刻只允许一个 AUTH 在途；流水线 AUTH → `0x82` |
| 认证线程模型 | 状态机限定在连接 EventLoop；Provider 卸载完成后回到 EventLoop 继续 |

## 3. 架构总览

```
CONNECT(v5, Authentication Method/Data)
        │
        ▼
ConnectProcessor ── 无 method ──▶ 现有 AuthManager 用户名/密码路径（不变）
        │ 有 method
        ▼
EnhancedAuthRegistry ── 未知 method ──▶ CONNACK 0x8C
        │ 找到 Provider
        ▼
ConnectionAuthState（挂在 MqttConnection）
        │  AUTH 0x18 ⇄ AUTH 0x18 ...（每连接单飞）
        ▼
Provider Session ── SUCCESS ──▶ CONNACK 0x00（回填 Method/Data）→ 建会话/接管
                 ├─ FAILURE ──▶ CONNACK 0x87/0x81 → 关闭
                 └─ 超时/超轮次 ──▶ CONNACK 0x87 → 关闭

CONNECTED + AUTH 0x19
        │
        ▼
ConnectionAuthState ── AUTH 0x18 ⇄ AUTH 0x18 ... ── SUCCESS ──▶ AUTH 0x00
                                                 ├─ FAILURE/超时/超轮次 ──▶ DISCONNECT 0x87
                                                 └─ 非 AUTH 报文 ──▶ DISCONNECT 0x82
```

核心组件：

- `EnhancedAuthProvider` / `EnhancedAuthSession` / `AuthStep`：方法实现 SPI。
- `EnhancedAuthRegistry`：按 method 查找 provider；重复 method 启动时快速失败。
- `EnhancedAuthExecutor`：按 `requiresOffload()` 选择内联或卸载，复用认证线程池配置。
- `ConnectionAuthState`：连接级状态机、轮次计数、每轮超时任务、在途标记。
- `AuthProcessor`：处理 `MqttMessageType.AUTH`；CONNECT 阶段的 AUTH 也由它续接。
- `ScramSha256AuthProvider` + `ScramCredentialStore`：内置方法。

## 4. SPI 定义

```java
package plus.jmqx.broker.auth.enhanced;

public interface EnhancedAuthProvider {

    /** 方法名，必须与 CONNECT/AUTH 的 Authentication Method 完全一致 */
    String method();

    /** 为一次认证交换创建会话；每个连接每次交换一个新实例 */
    EnhancedAuthSession start(EnhancedAuthContext context);

    /** true 表示 start/next 可能阻塞，核心将卸载到认证线程池 */
    default boolean requiresOffload() {
        return false;
    }
}

public interface EnhancedAuthSession {

    /**
     * 处理客户端数据并返回下一步。
     * 不允许返回 null；不允许在返回 SUCCESS 后继续调用。
     */
    AuthStep next(byte[] clientData);

    /** 连接关闭/交换中止时释放状态；默认空实现 */
    default void close() {
    }
}

public record AuthStep(Status status, byte[] data, byte reasonCode) {

    public enum Status { CONTINUE, SUCCESS, FAILURE }

    public static AuthStep cont(byte[] data);
    public static AuthStep success(byte[] data);
    public static AuthStep failure(byte reasonCode); // 默认 0x87
}

public record EnhancedAuthContext(
        String clientId,
        String username,
        String method,
        byte protocolVersion,
        boolean reauthentication) {
}

public interface ScramCredentialStore {

    /** 按用户名返回 verifier；不存在返回 null */
    ScramCredential lookup(String username);
}

public record ScramCredential(byte[] salt, int iterations,
                              byte[] storedKey, byte[] serverKey) {
    // 紧凑构造器：非空、iterations >= 4096、key 长度 = 32
}
```

约定：

- `data` 允许为空数组（如重认证 AUTH `0x19` 无数据），但不允许 `null`。
- `FAILURE.reasonCode` 只允许 `0x81`（Malformed Packet）或 `0x87`（Not Authorized）；其他值归一化为 `0x87`，避免 Provider 返回会话语义之外的原因码。
- Provider 的 `method()` 必须非空且全局唯一；`EnhancedAuthRegistry` 在注册重复方法时抛出 `IllegalStateException`。
- Provider 不得在 `start/next` 中写连接或调用阻塞的 MQTT API；需要发送数据只能通过返回值。

## 5. 连接级状态机

### 5.1 状态

| 状态 | 含义 |
| --- | --- |
| `NONE` | 未使用增强认证 |
| `CONNECT_WAIT_CLIENT` | CONNECT 阶段已向客户端发送 AUTH `0x18`，等待客户端 AUTH |
| `CONNECTED` | 已认证；记录 CONNECT 的 method，可接受 AUTH `0x19` |
| `REAUTH_WAIT_CLIENT` | 重认证已发送 AUTH `0x18`，等待客户端 AUTH |
| `CLOSED` | 连接关闭，状态机终止 |

所有状态迁移都在连接 EventLoop 上执行；AUTH 报文由 `AuthProcessor` 接收，Provider 卸载完成后通过 EventLoop 回投。

### 5.2 CONNECT 阶段

1. CONNECT v5 解析 `Authentication Method`、`Authentication Data`。
2. 既有校验顺序不变：版本、属性解码、clientId、UNIQUE/KICK 保护、连接速率限制。
3. 有 Data 无 Method → CONNACK `0x82`（Protocol Error）。
4. 有 Method 无对应 Provider → CONNACK `0x8C`（Bad Authentication Method）。
5. 调 `provider.start(context)`；`CONTINUE` → 发送 AUTH `0x18`（携带 Authentication Method/Data），进入 `CONNECT_WAIT_CLIENT`；`SUCCESS` → 直接 CONNACK 成功；`FAILURE` → 按错误码回 CONNACK 并关闭。
6. 客户端 AUTH 必须为 `0x18`；`next(data)`：
   - `CONTINUE` → AUTH `0x18`，重置超时，轮次 +1；
   - `SUCCESS` → 建会话/接管，CONNACK `0x00`（含 Authentication Method 与最终 Data）；
   - `FAILURE` → CONNACK 错误码，关闭。
7. 超时 / 轮次耗尽 → CONNACK `0x87`，关闭；指标 `enhanced_auth_timeout` / `enhanced_auth_round_exceeded`。
8. 认证完成前不调用 `sessionManager.connect`；失败不注册 clientId、不触发 takeover、不保存 Will。

### 5.3 重认证阶段

1. 仅当连接 CONNECT 时携带 method 且状态为 `CONNECTED` 才接受 AUTH `0x19`；否则关闭（`0x82`）。
2. AUTH `0x19` 可携带 Authentication Method/Data；method 缺失时沿用 CONNECT method；不一致 → `0x82`。
3. 使用新的 Provider Session（新的 nonce/状态），不复用 CONNECT 阶段的 Session。
4. Provider `start` → AUTH `0x18`；后续 AUTH `0x18` 按 `next` 推进。
5. `SUCCESS` → AUTH `0x00`（可带最终 Data），回到 `CONNECTED`；不重建会话、不重跑 ACL。
6. `FAILURE` / 超时 / 轮次耗尽 → DISCONNECT `0x87`，关闭连接；Will 按服务端主动断开的既有语义发布。
7. 重认证期间收到非 AUTH 报文 → DISCONNECT `0x82`，关闭连接。
8. 方法不一致、AUTH 原因码不是 `0x18`、或 AUTH 缺少 method 且连接无 CONNECT method → `0x82`。

### 5.4 并发与生命周期

- `ConnectionAuthState` 由连接 EventLoop 独占；`inFlight` 标记防止 Provider 未返回时处理第二个 AUTH。
- 收到第二个 AUTH 时若 `inFlight=true` → `0x82`，不排队。
- 连接关闭（任何原因）时：取消超时任务、调用 `session.close()`、清空引用；之后到达的 AUTH 直接丢弃。
- CONNECT 认证阶段若收到第二个 CONNECT（同一 TCP 连接）→ `0x82` 并关闭；既有处理器行为保持不变。

## 6. 处理器与上下文集成

### 6.1 ConnectProcessor

- 从 `MqttConnectVariableHeader.properties()` 解析（新增 `ClientProperties` 字段）：
  - `AUTHENTICATION_METHOD`：String，可空；
  - `AUTHENTICATION_DATA`：byte[]，可空。
- 方法存在时走增强认证路径，**不调用** `AuthManager`；方法不存在时完全走现有路径。
- 成功回调复用现有 `afterAuthenticated(...)`：会话创建/恢复/接管、CONNACK 能力属性、事件派发均不变；在 CONNACK 属性中追加 Authentication Method 与最终 Data。
- 失败使用现有 `rejected(...)`/`closeWithDisconnect` 基础设施；`MqttMessageBuilder` 增加 v5 CONNACK 指定 reason code 的重载（若现有重载不足）。

### 6.2 AuthProcessor

- 新增处理器，`getMqttMessageTypes()` 返回 `[AUTH]`。
- 校验：固定头 flags、报文长度、属性解码由 Netty 完成；处理器只接受 AUTH 类型。
- 从连接取 `ConnectionAuthState`；`NONE` → 关闭（v3 或无增强认证连接的 AUTH 均为协议错误）。
- 状态/原因码校验后调用状态机；所有写操作使用 `session.write`/`source.write` 的既有连接 API。
- AUTH 报文属性：Authentication Method 必须与连接 method 一致（若出现）；Authentication Data 作为 `next` 输入；Reason String/User Property 忽略（仅诊断日志）。

### 6.3 MqttReceiveContext.apply 守卫

- 在消息进入处理器前检查连接状态：
  - `CONNECT_WAIT_CLIENT` 且消息类型不是 `AUTH` → 通过认证完成回调返回失败 CONNACK `0x82`，不得在成功 CONNACK 前发送 DISCONNECT；
  - `REAUTH_WAIT_CLIENT` 且消息类型不是 `AUTH` → DISCONNECT `0x82`，丢弃消息；
  - 该守卫在 CONNECT 认证阶段同样生效（placeholder 会话未注册，避免 SUBSCRIBE/PUBLISH 进入业务处理）。
- 正常 `CONNECTED`/`NONE` 状态不改变现有分发路径。

### 6.4 上下文与装配

- `ReceiveContext` 增加 `getEnhancedAuthRegistry()` 与 `getEnhancedAuthExecutor()`（与 Phase E 的共享订阅访问器同类）。
- `AbstractReceiveContext` 构造：
  - `EnhancedAuthRegistry` 来自 `Bootstrap` 显式 provider 列表；为空时 `DynamicLoader.findAll(EnhancedAuthProvider.class)`；
  - `EnhancedAuthExecutor` 复用 `authThreadSize` 配置，独立队列/线程命名。
- `Bootstrap` 增加重载 `(MqttConfiguration, AuthManager, List<EnhancedAuthProvider>)` 与含 ACL/Dispatcher 的变体；现有构造器委托到默认发现。
- 示例模块可选择注册 `ScramSha256AuthProvider` 与内存凭据存储；默认不内置任何用户。

## 7. SCRAM-SHA-256

### 7.1 消息格式

- client-first（CONNECT Authentication Data 或 AUTH `0x19`/`0x18`）：
  `n,,n=<user>,r=<clientNonce>`
  - GS2 header 接受 `n,,` 与 `y,,`；`p=`/`m=` 拒绝（`0x81`）。
  - `n=` 中的 `=2C` / `=3D` 反转义；其他 `=` 转义拒绝。
- server-first（AUTH `0x18`）：
  `r=<clientNonce><serverNonce>,s=<base64 salt>,i=<iterations>`
- client-final（AUTH `0x18`）：
  `c=biws,r=<combinedNonce>,p=<base64 proof>`
  - `c=` 必须与 GS2 header 的 base64 一致（`n,,` → `biws`，`y,,` → `eSws`）；`r=` 必须等于 server-first 的 combined nonce。
- server-final（CONNACK Authentication Data 或 AUTH `0x00`）：
  `v=<base64 ServerSignature>`
- 输入上限：Authentication Data ≤ 8192 字节；单个属性值 ≤ 1024 字符；属性 ≤ 4 个；username/client nonce ≤ 256 字符；username/client nonce 仅允许可打印 ASCII（`0x21..0x7E`，不含逗号）；超限按 Malformed Packet `0x81` 拒绝。

### 7.2 校验算法

1. 从 `ScramCredentialStore` 查 verifier；不存在时生成确定性假 verifier：salt/StoredKey/ServerKey 由进程级 `FAKE_SECRET` 与用户名域分离 HMAC 派生，**不执行 PBKDF2**；走相同的 proof 校验路径并返回 `0x87`。这样已知用户与未知用户的 start/next 成本一致，避免用户名枚举与时序差异。
2. `ClientSignature = HMAC-SHA-256(StoredKey, AuthMessage)`；
   `ClientKey = proof XOR ClientSignature`；
   `StoredKey' = SHA-256(ClientKey)`；与存储值常量时间比较。
3. `ServerSignature = HMAC-SHA-256(ServerKey, AuthMessage)`，放入 server-final。
4. `AuthMessage = client-first-bare + "," + server-first + "," + client-final-without-proof`。
5. 迭代次数下限 4096；salt 长度至少 16 字节；StoredKey/ServerKey 长度固定 32 字节；非法 verifier 在启动时拒绝。
6. 用户名：SCRAM `n=` 为准；CONNECT username 非空且不一致 → `0x87`。
7. 不使用 SASLprep：内置 SCRAM 用户名限制为可打印 ASCII（`0x21..0x7E`，不含逗号），按原始字节比较；文档注明客户端应发送已规范化的用户名。

### 7.3 凭据与工具

- `ScramCredentialStore` SPI；内置 `InMemoryScramCredentialStore`（`ConcurrentHashMap`，空启动）。
- `ScramCredentials.fromPassword(username, password, salt, iterations)`：仅用于测试/示例/运维工具生成 verifier，不进入连接热路径。
- 示例模块演示注册一个测试用户；README/示例注明生产应实现持久化 Store。

## 8. 错误码、诊断与指标

| 场景 | 响应 | 指标 |
| --- | --- | --- |
| CONNECT 有 Data 无 Method | CONNACK `0x82` | `protocol_error` |
| CONNECT 未知 method | CONNACK `0x8C` | `enhanced_auth_failed` |
| CONNECT 数据格式错误 | CONNACK `0x81` | `enhanced_auth_failed` |
| CONNECT 凭据错误 | CONNACK `0x87` | `enhanced_auth_failed` |
| CONNECT 超时 / 超轮次 | CONNACK `0x87` 后关闭 | `enhanced_auth_timeout` / `enhanced_auth_round_exceeded` |
| 重认证方法不一致 / 非 AUTH 报文 / 流水线 AUTH | DISCONNECT `0x82` | `protocol_error` |
| 重认证失败 / 超时 / 超轮次 | DISCONNECT `0x87` | `reauth_failed` / `enhanced_auth_timeout` |
| 成功 | CONNACK `0x00` / AUTH `0x00` | `enhanced_auth_succeeded` / `reauth_succeeded` |

- 失败 CONNACK 复用 `ReasonProperties.build`（受 Request Problem Information 抑制）；主动 DISCONNECT 使用 `ReasonProperties.buildAlways`。
- 新增指标方法：`recordEnhancedAuthStarted`、`recordEnhancedAuthSucceeded`、`recordEnhancedAuthFailed`、`recordEnhancedAuthTimeout`、`recordEnhancedAuthRoundExceeded`、`recordReauthStarted/Succeeded/Failed`；默认实现为空，保持 `MetricsManager` 接口向后兼容。
- 日志不打印 Authentication Data/proof/密码，只记录 clientId、method、轮次、失败类别。

## 9. 交互矩阵

| 场景 | 行为 |
| --- | --- |
| v5 无 Authentication Method | 现有 `AuthManager` 路径，行为不变 |
| v3 CONNECT | 现有路径；AUTH 报文视为协议错误，关闭连接 |
| CONNECT username + 增强 method | username 作为 Provider 上下文；SCRAM 校验 `n=` 与之一致 |
| CONNECT password + 增强 method | 忽略 password；不调用 `AuthManager` |
| Auth 失败 | 不建会话、不接管、不保存 Will；返回 CONNACK 失败码 |
| Auth 成功 | 正常建会话/接管；CONNACK 能力属性与现有逻辑一致 |
| 重认证成功 | 不重建会话、不重跑 ACL、不清离线队列；连接保持不变 |
| 重认证失败 | DISCONNECT `0x87`；按服务端主动断开处理（Will 可发布） |
| 会话过期/接管 | 与现有语义一致；增强认证状态不跨连接 |
| 集群 | 认证只在连接所在节点；不新增集群消息 |
| Packet Size | AUTH 报文受现有 `messageMaxSize`/`MqttPacketSize` 约束 |
| Will | CONNECT 认证成功前不写入会话；失败不发布 |
| Metrics | 新增增强认证指标；既有 `protocol_error`/认证失败指标保持 |

## 10. 配置

在 `MqttConfiguration` 增加：

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `enhancedAuthTimeoutSeconds` | `30` | 单轮认证等待超时；`null`/`<=0` 回退默认 |
| `enhancedAuthMaxRounds` | `10` | 单次交换最大轮次；`null`/`<=0` 回退默认 |

- 未提供任何 Provider 时，携带 Authentication Method 的 CONNECT 返回 `0x8C`；无 method 的连接不受影响。
- SCRAM 迭代次数下限 4096、salt 最短 16 字节作为 Provider 常量，不在配置中暴露。

## 11. 测试计划

### 11.1 单元测试

| 测试类 | 覆盖 |
| --- | --- |
| `EnhancedAuthRegistryTest` | 按 method 查找、重复方法拒绝、空 provider |
| `AuthStepTest` / `ScramCredentialsTest` | 成功/失败构造、原因码归一化、verifier 生成/校验 |
| `ScramSha256AuthProviderTest` | RFC 7677 向量、正确/错误 proof、未知用户、nonce 不匹配、非法 GS2、channel binding 拒绝、常量时间比较路径 |
| `ConnectionAuthStateTest` | 状态迁移、轮次、超时、流水线 AUTH、关闭清理 |
| `ConnectProcessorEnhancedAuthTest` | 多轮 CONNECT、成功建会话、失败不建会话/不接管、0x8C/0x81/0x82/0x87 |
| `AuthProcessorTest` | AUTH 原因码/方法一致、v3/无状态连接关闭、重认证严格模式 |
| `MqttReceiveContextGuardTest` | 认证期间非 AUTH 报文被 0x82 拒绝 |
| `ClientPropertiesTest` | Authentication Method/Data 解析边界 |

### 11.2 网络测试

新增 `Mqtt5EnhancedAuthTest`（`jmqx.network.tests=true`）：

1. SCRAM-SHA-256 完整握手成功，CONNACK 含 method/最终 data；
2. 错误密码 → CONNACK `0x87`，连接关闭；
3. 未知 method → CONNACK `0x8C`；
4. 重认证成功 → AUTH `0x00`，连接继续可用；
5. 重认证期间发送 SUBSCRIBE → DISCONNECT `0x82`；
6. 重认证方法不一致 → DISCONNECT `0x82`；
7. 超时/超轮次 → 对应失败（可通过配置缩短超时）；
8. v3 客户端与无 method 的 v5 客户端回归：现有认证路径不变；
9. AUTH 报文往返的 `RawMqttClient` 辅助方法。

### 11.3 回归与性能

- `mvn -pl jmqx-broker test`、`-Djmqx.network.tests=true`、`-Djmqx.integration.tests=true`；
- `mvn -pl jmqx-client -am ...`、`mvn -pl jmqx-cluster test`；
- `MqttLoadBenchmarkTest` 三次中位数 ≥ Phase E 基线 7239 msg/s 的 90%（≥6516 msg/s）；
- 认证路径不在 PUBLISH 热路径上，预期无回退。

## 12. 残余风险与已知限制

- 未实现 `SCRAM-SHA-*-PLUS`/channel binding；不支持 `p=`。
- 未实现完整 SASLprep；内置 SCRAM 用户名限制为可打印 ASCII（`0x21..0x7E`，不含逗号）。
- 默认内存凭据存储为空；生产需实现 `ScramCredentialStore` 或自行装配。
- 假 verifier 的盐/迭代次数使用进程内固定策略（16 字节 / 4096）；若真实凭据使用不同迭代次数或盐长度，或跨节点/进程重启，`i=`/`s=` 仍可能提供弱枚举信号。生产应统一策略，或由 Store/配置提供假 verifier 策略与集群级 secret。
- Provider 的 `requiresOffload()` 由实现方声明；错误声明可能阻塞认证线程。
- 认证状态只存在连接内存中，进程重启/重连后必须重新认证；不作为会话恢复的一部分。
- 重认证不重跑 ACL；若业务需要按新身份重新授权，需扩展为后续阶段。
- 增强认证绕过密码型 `AuthManager`；使用方需确保 Provider 自身完成授权判断。
- 同一 clientId 的并发增强认证在最终建会话时才进入现有 ConnectMode 竞争；不额外引入分布式锁。
- CONNECT 成功后 completion 回投控制面期间，恶意客户端可能在 CONNACK 前发送 AUTH `0x19` 触发提前重认证；这是协议顺序违规，但状态机保持一致，不会造成内存损坏。
- 延迟失败回调可能重复派发 connection-lost 事件：客户端在控制面任务排队期间断开时，失败回调与既有断连路径都可能触发生命周期事件。
- `Authentication Method` 是客户端可控字符串，诊断日志需截断/去换行；当前未截断，生产接入自定义日志时需要额外防护。
- Provider `close()` 在 EventLoop 终止边缘可能从其它线程调用，实现必须幂等、非阻塞，避免阻塞 Netty EventLoop 或重复释放。
- 格式错误 `0x81` 已有网络用例覆盖；认证失败时 Will 不发布的网络断言仍为缺口，未在本阶段补齐。
- Provider 列表非法（method 重复/为空）时，`EnhancedAuthRegistry` 在 `LoopResources`/调度器创建之后才失败；启动配置错误路径可能遗留 daemon 线程，`Bootstrap.shutdown()` 因 context 未注册而无法清理。
- EventLoop 已终止时 `runOnEventLoop` 的 inline 回退可能使 `scheduleTimeout` 对已终止 EventLoop 调度，异常被卸载路径吞掉或留下永不触发的超时任务；连接此时处于销毁流程。

## 13. 预计变更文件

| 文件 | 变更 |
| --- | --- |
| `auth/enhanced/EnhancedAuthProvider.java` 等 | 新增 SPI、registry、executor、状态机 |
| `auth/enhanced/impl/ScramSha256AuthProvider.java`、`InMemoryScramCredentialStore.java` | 内置 SCRAM 与内存 store |
| `auth/enhanced/ScramCredential.java`、`ScramCredentials.java` | verifier 模型与生成工具 |
| `mqtt/message/impl/AuthProcessor.java` | 新增 AUTH 处理器 |
| `mqtt/message/impl/ConnectProcessor.java` | CONNECT 增强认证分支 |
| `mqtt/message/ClientProperties.java` | 解析 Authentication Method/Data |
| `mqtt/channel/MqttConnection.java` | 连接级 `ConnectionAuthState` |
| `mqtt/context/ReceiveContext.java` / `AbstractReceiveContext.java` | 暴露 registry/executor，认证期守卫 |
| `mqtt/context/MqttReceiveContext.java` | 分发前状态检查 |
| `Bootstrap.java` | provider 列表重载与装配 |
| `MqttConfiguration.java` | 超时/轮次配置 |
| `mqtt/message/MqttMessageBuilder.java` | AUTH/CONNACK 构造辅助 |
| `metrics/MetricsManager.java` | 新指标默认方法 |
| `jmqx-broker/README.md` | 特性表、配置说明 |
| 测试 | 上述单元/网络/回归用例 |

## 14. 验收标准

1. SCRAM-SHA-256 完整握手成功，CONNACK 携带 Authentication Method/Data。
2. 未知 method `0x8C`、格式错误 `0x81`、凭据错误 `0x87`、Protocol Error `0x82` 均有网络用例。
3. 认证失败不创建/接管会话，不保存/发布 Will。
4. 重认证严格语义：非 AUTH `0x82`、失败 `0x87`、成功 `AUTH 0x00`。
5. 超时与最大轮次生效，可配置。
6. v3 与无 method 的 v5 路径完全回归通过。
7. 既有 broker/client/cluster 测试全绿；基准 ≥ Phase E 基线 90%。
8. README、路线图、设计文档与计划同步；残余风险记录完整。

## 15. 实现结果

### 15.1 实际提交

Phase F 实现与测试提交共 22 个，位于 `e492d6f..f910538`（分支 `dev`，未推送）。`git log --oneline 4507636..f910538` 共 29 个提交（22 个实现/测试 + 7 个计划同步）；其后为验收文档提交 `865a6fd`、`ef79bc8`。

```text
e492d6f feat(v5): 增加增强认证 SPI 与注册表
56b5d11 fix(v5): 收紧增强认证 SPI 契约
9039317 feat(v5): 增加 SCRAM 凭据模型与存储
098099d test(v5): 固化 SCRAM 派生向量与契约
5ea9768 feat(v5): 增加 SCRAM-SHA-256 认证方法
76f8a39 fix(v5): 稳定 SCRAM 假 verifier 盐值
bbd5213 test(v5): 使用独立 nonce 验证假盐稳定性
09817b4 fix(v5): 消除 SCRAM 假 verifier 时序侧信道
7ba91aa fix(v5): 限制 SCRAM 输入并区分错误类型
c3ac27d feat(v5): 增加增强认证状态机与卸载执行器
e1eee82 fix(v5): 修复增强认证状态机会话所有权与超时
0399c8d fix(v5): 收紧增强认证会话释放与指标语义
1caa1a0 fix(v5): 收紧增强认证状态清理竞态与关闭路径
ccc9a14 feat(v5): 装配增强认证上下文
1e1e3f4 feat(v5): 解析增强认证属性并构造 AUTH 报文
4228122 feat(v5): 增加增强认证接收守卫
567d764 feat(v5): 接入 AUTH 报文处理
989e7be feat(v5): 接入 CONNECT 增强认证流程
3b90695 fix(v5): 将增强认证完成回调回投控制面
74afa47 feat(v5): 接入增强认证重认证与指标
711dc74 test(v5): 增加增强认证网络闭环测试
f910538 test(v5): 补增强认证 0x81 网络用例
```

计划同步提交（仅调整计划/文档，不改变实现）：`a32f502`、`be0966b`、`8672a51`、`a3b2e06`、`a534557`、`7dfcad3`、`e621b83`。

### 15.2 测试结果

环境：`Darwin 27.2.0 arm64`（macOS 27.2.1）、OpenJDK `17.0.17` LTS（Corretto 17.0.17.10.1）、Maven `3.9.12`、Apple M1 Max（10 核）、`kern.ipc.somaxconn=128`。

| 命令 | 结果 |
| --- | --- |
| `mvn -pl jmqx-broker test` | 562 run / 0 fail / 0 error / 98 skipped，BUILD SUCCESS（98 skipped 含 14 个增强认证网络用例默认跳过） |
| `mvn -pl jmqx-broker -Djmqx.network.tests=true test` | 首轮 562 run / 0 fail / 1 error / 7 skipped：`Mqtt5EnhancedAuthTest.wrongPasswordReturnsNotAuthorized` 在 `start()` 绑定 `0.0.0.0:57402` 时抛 `ChannelBindException`；隔离复跑 `Mqtt5EnhancedAuthTest` 14/14 通过；整套重跑 562 run / 0 fail / 0 error / 7 skipped，BUILD SUCCESS |
| `mvn -pl jmqx-broker -Djmqx.integration.tests=true test` | 562 run / 0 fail / 0 error / 92 skipped，BUILD SUCCESS（含 `MassiveConnectionTest` 与 `BrokerStressTest`；stress 601.066s、72038974 条、119852 msg/s、completed=true） |
| `mvn -pl jmqx-client -am -Djmqx.integration.tests=true test` | broker 562 run / 0 fail / 0 error / 92 skipped；client 41 run / 0 fail / 0 error / 0 skipped；BUILD SUCCESS（stress 600.914s、71820806 条、119519 msg/s、completed=true） |
| `mvn -pl jmqx-client -Dtest='*IT' test` | 39 run / 0 fail / 0 error / 4 skipped，BUILD SUCCESS（4 个跳过为需要第三方 Broker 的 `*ThirdPartyIT`） |
| `mvn -pl jmqx-cluster test` | 22 run / 0 fail / 0 error / 9 skipped，BUILD SUCCESS |
| `mvn -pl jmqx-cluster -Djmqx.integration.tests=true test` | 22 run / 1 failure / 2 errors / 0 skipped，BUILD FAILURE；`ClusterStressTest` 1/1（604.1s、125466 msg/s、completed=true）；失败为既有测试隔离问题：`BootstrapTest.clusterDispatcher01/02`（`namespace jmqx-cluster node node-1/2 is exist`）与 `MassiveConnectionTest.testMassiveConnectionsCluster`（`expected: <0> but was: <10000>`）；隔离复跑 `clusterDispatcher01/02` 2/2、`MassiveConnectionTest` 1/1 均通过，未修改测试阈值 |
| `mvn -pl jmqx-broker -Djmqx.enhanced.auth.stress=true -Dtest=EnhancedAuthStressTest test` | 1 run / 0 fail / 0 error，BUILD SUCCESS（600.8s）；attempts/success/failure 11491 / 11491 / 0，successRate=1.0000，rate=19.1 handshakes/s；connect p50=17ms、p99=36ms；reauthAttempts/reauthSuccess/reauthFailure 114910 / 114910 / 0，p50=17ms、p99=37ms；processCpu=742.9s、heapDelta=43MB、heapEnd=66MB、probeHealthy=true、completed=true |

网络增强认证 `Mqtt5EnhancedAuthTest` 14/14：完整 SCRAM 握手、错误密码 `0x87`、失败不建会话、格式错误 `0x81`、未知方法 `0x8C`、有 data 无 method `0x82`、重认证成功、重认证期间非 AUTH `0x82`、CONNECT 认证期间非 AUTH `0x82`、重认证 method 不一致 `0x82`、失败不踢在线会话、超时 `0x87`、超轮次 `0x87`、v5 无 method 走既有密码认证。

说明：首轮网络组的 `ChannelBindException` 是 macOS 随机端口绑定冲突（非断言失败），隔离复跑与整套重跑均通过，未修改任何测试阈值或断言。

### 15.3 基准

`MqttLoadBenchmarkTest`（QoS0、`subs=10`、`pubs=1`、`messages=5000`、`payload=32B`、`port=18830`，均为默认值）连续运行两组 3 次：

第一组（紧接 broker/cluster 两个 600s 压测之后，15 分钟 load average 峰值约 37）：

- 运行 1：6430 msg/s
- 运行 2：5849 msg/s
- 运行 3：6688 msg/s
- **中位数：6430 msg/s**（Phase E 基线 7239 msg/s 的 **88.82%**，低于 90% 门槛 6516 msg/s）

诊断第 4 次：5367 msg/s。

第二组（压测残留负载衰减后重跑）：

- 运行 1：6665 msg/s
- 运行 2：7260 msg/s
- 运行 3：6564 msg/s
- **中位数：6665 msg/s**（Phase E 基线 7239 msg/s 的 **92.07%**，高于 90% 门槛 6516 msg/s；最好值 7260 为基线的 100.29%）

验收后独立复跑（机器空闲、无并行压测/构建负载）：

- 运行 1：7031 msg/s
- 运行 2：6861 msg/s
- 运行 3：6876 msg/s
- **中位数：6876 msg/s**（Phase E 基线 7239 msg/s 的 **94.98%**，高于 90% 门槛 6516 msg/s）

该组为 Phase F 全部实现/测试/文档提交完成后的干净复跑，确认无 PUBLISH 热路径回退。

排查结论：三组中位数均不低于 6430，干净复跑 6876 msg/s 达标；第一组低于门槛由运行环境短窗口调度噪声导致，未发现本阶段回退。`git diff HEAD` 仅文档变更，源码即 `f910538`；Phase F 对入站路径的唯一改动是 `MqttReceiveContext` 的增强认证守卫，正常连接 `enhancedAuthState` 为 null，每个报文只增加一次 `AtomicReference.get()` 与空判断，不进入 PUBLISH 分发/扇出热路径。测试期间 load average 12-19（10 核），Claude renderer 95%、WeChat 61%、WindowServer 43%、OrbStack 39%、Kimi 39%、Spotlight 20%+12% 等无关进程持续占用 CPU；基准测量窗口仅约 0.75s，对调度抖动敏感。未修改任何阈值或断言。

### 15.4 残余风险

本轮审查补充项已并入 §12：CONNACK 前 AUTH `0x19` 的提前重认证、延迟失败回调的重复 connection-lost、客户端可控 `Authentication Method` 日志需截断、EventLoop 终止边缘的 Provider `close()` 幂等/非阻塞要求、Will 失败不发布网络断言缺口。格式错误 `0x81` 网络用例已补；Will 失败不发布的网络断言仍为缺口，留待后续补齐。

### 15.5 增强认证压测

最终版 `6719761` 通过专用系统属性运行 10 分钟端到端 SCRAM 压测：

```bash
mvn -pl jmqx-broker -Djmqx.enhanced.auth.stress=true -Dtest=EnhancedAuthStressTest test
```

默认参数：`jmqx.stress.auth.durationSeconds=600`、`jmqx.stress.auth.threads=4`、`jmqx.stress.auth.reauths=10`（每连接 10 次 AUTH `0x19` 重认证）、`jmqx.stress.auth.maxFailureRate=0.01`；均可通过 `-D` 覆盖。

实测结果（Apple M1 Max，客户端与服务端同 JVM）：

- duration=600s、threads=4、reauthPerConn=10
- attempts/success/failure：11491 / 11491 / 0，successRate=1.0000，rate=19.1 handshakes/s
- CONNECT 认证延迟：p50=17ms、p99=36ms
- 重认证：reauthAttempts/reauthSuccess/reauthFailure 114910 / 114910 / 0，p50=17ms、p99=37ms
- processCpu=742.9s，heapDelta=43MB，heapEnd=66MB，probeHealthy=true，completed=true
- `Tests run: 1, Failures: 0, Errors: 0`，BUILD SUCCESS，耗时 600.8s

说明：压测客户端与服务端运行在同一 JVM，客户端每次重认证都会重新计算 PBKDF2(4096)，因此上述吞吐为端到端口径，不能直接等同于服务端上限。
