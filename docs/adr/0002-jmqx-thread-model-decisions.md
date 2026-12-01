# ADR-0002: jmqx 线程模型落地决议（R3/R6/R7/R8）

- **日期**: 2026-12-01
- **状态**: Accepted
- **关联**: [ADR-0001 Schedulers 选型](./0001-reactor-schedulers-for-mqtt-broker.md)、
  [Roadmap](./0001-roadmap-schedulers-alignment.md)
- **范围**: `jmqx-broker` + `jmqx-cluster` 生产路径

本文记录 roadmap 剩余项（R8 池指标、R3 集群 EL/ctrl 决议、R7 Session 亲和审查、R6 基准报告）的
落地结果，以及相对 ADR-0001 的偏差与重新评估条件。

---

## 1. R3 — 集群 EL / cluster-ctrl 决议

### 现状

- `ScubeClusterRegistry` 使用 ScaleCube `ClusterImpl` + `TcpTransportFactory`，ScaleCube 自行创建
  transport 线程（Netty event loop）。jmqx 不注入 `LoopResources`，也没有独立的 `cluster-el`。
- 集群**出站**扩散（`MessageProxy`、Subscribe/Unsubscribe/Connect、定向投递）通过
  `SchedulerTasks.subscribeOnCluster` 落到 `jmqx-cluster`（`newBoundedElastic`，由
  `clusterThreadSize` / `clusterQueueSize` 配置，默认 `max(CPU*2, 8)`）。
- 集群**入站**消息在 `ClusterReceiver` 中订阅 `cluster.handlerClusterMessage()`，回调运行在
  ScaleCube 的 transport 线程；回调只做 `MessageDispatcher.dispatch`（投递到
  `jmqx-publish` / `jmqx-control` Sink）或路由表 `ConcurrentHashMap` 更新，不做阻塞调用、不做 fan-out。
- 路由表：`sessionNodes` / `topicNodes` / `prefixIndex` / `matchCache` 均为 `ConcurrentHashMap`，
  无单线程控制面；成员事件由 ScaleCube 回调更新。

### 决议

1. **不引入独立 `cluster-el`**：ScaleCube 的 transport 线程由库管理，强行替换收益低、侵入大；
   出入站业务已分别落在 `jmqx-cluster` / `jmqx-publish|control`，与客户端 EL 解耦。
2. **不引入 `cluster-ctrl` single**：路由表使用 CHM 无锁合并，当前写入频率低、冲突小；
   引入 single 会增加一次调度和单点背压，收益不足。
3. **接受「入站回调运行在 ScaleCube transport 线程」的偏差**：回调必须保持非阻塞；若未来在
   `ClusterReceiver` 增加重逻辑，应先 `publishOn(jmqx-cluster)` 再执行。
4. **重新评估触发条件**：
   - 成员抖动/路由不一致在客户端大流量下可观测；
   - ScaleCube transport 线程与客户端 EL 出现 CPU 争用；
   - 引入 Raft/leader 控制面或磁盘路由表；
   - 集群消息处理逻辑超出「dispatch + CHM 更新」。

---

## 2. R6 — Dispatch 基准报告（EL 直处理 vs publish-io）

### 基准方法

`DispatcherBenchmarkTest`（单 JVM 微基准，20,000,000 条，16B payload，无网络、无 fan-out、无背压）：

| 管道 | 说明 | 耗时 | 吞吐 |
|---|---|---:|---:|
| legacy | Sink + `publishOn` + 每消息 `subscribe` | 8.458s | 2,364,639 msg/s |
| optimized | Sink + `publishOn` + `flatMap` 同步处理 | 3.903s | 5,124,896 msg/s |
| direct | 调用线程直接处理（模拟 EL 直处理） | 1.501s | 13,325,499 msg/s |

> 注：direct 不是真实 EL；它只度量「去掉 Sink/publishOn 调度」的 CPU 开销，不含网络、主题匹配、
> fan-out、编码解码与背压。

### 结论

- 当前 `optimized`（生产路径）相对 direct 的调度开销约 **120 ns/条**；在 10w msg/s 量级下约
  1.2% CPU，相对网络与 fan-out 可忽略。
- direct 的 2.6× 提升只在「极小包 + 极高消息率 + 单线程可饱和」时才有意义；它会牺牲 EL 隔离、
  背压与顺序保证，**不改变默认拓扑**。
- **不启用 QoS0 EL 旁路**。若未来端到端基准（含网络/fan-out）显示 publishOn 开销 > 5%，
  再考虑按消息类型/QoS 做可配置旁路。
- 端到端参考（本地，单节点）：QoS1 8 客户端 120s ≈ 116k msg/s；QoS2 60s ≈ 13.5k msg/s；
  集群双节点 30s ≈ 99k msg/s。均满足当前目标。

---

## 3. R7 — MqttSession 并发亲和审查

### 机制

| 字段 | 写者 | 读者 | 可见性机制 |
|---|---|---|---|
| `connection` | `init` | `write` / `close` / 日志 | `volatile`，初始化后只读 |
| `clientId` | `initSession`（CONNECT） | fan-out / registry / metrics | `volatile` |
| `status` | ConnectProcessor / close | PublishProcessor / 离线过滤 / registry | `volatile`（INIT→ONLINE→OFFLINE） |
| `authTime` / `connectTime` | ConnectProcessor | dispatch / metrics | `volatile long` |
| `sessionPersistent` | ConnectProcessor | close / topics 清理 | `volatile` |
| `will` | ConnectProcessor / DISCONNECT 置空 | close 时遗嘱发布 | `volatile` 引用；`Will` 字段赋值后不再修改 |
| `keepalive` / `username` / `address` / `protocolVersion` | CONNECT / init | dispatch / ACL / 日志 | `volatile` |
| `topics` | init / SubscribeTopic link & unlink | registry / fan-out | `CopyOnWriteArraySet` |
| `isCluster` | init / ConnectProcessor | dispatch / fan-out | `volatile Boolean` |
| `atomicInteger` | init / `generateMessageId` | `generateMessageId` | `AtomicInteger` |
| `mqttMessageSink` | init | `write` | `volatile`（无状态单例语义） |
| `qos2MsgCache` | PUBLISH / PUBREL | PUBLISH / PUBREL | `ConcurrentHashMap` |
| `maxInflightQos2` | 配置/init | `cacheQos2Msg` | `volatile int` |
| `replyMqttMessageMap` | init / cancelRetry | 重试 | `ConcurrentHashMap` |
| `closeDisposable` | `registryDelayTcpClose` / `disposableClose` | close | `volatile` |
| `timeAckManager` | init | 重试 | `volatile` |

### 结论与残余风险

- 跨线程可变字段已加 `volatile`；集合类字段保持 COW/CHM 并发容器。
- `status` 采用简单的 `volatile` 状态位，不是 CAS 状态机；`ONLINE→OFFLINE` 与 fan-out 并发时，
  可能把消息写入正在关闭的会话。写路径会检查 channel active / `isWritable`，最坏为消息丢失
  （离线会话已有队列兜底由 `status` 分支处理）。当前接受该语义；若未来要求严格状态机，
  可改为 `AtomicReference<SessionStatus>` + CAS。
- `will` 在 DISCONNECT 时置空、在 close 时读取；`volatile` 保证可见性，读到 null 即跳过遗嘱。
- 本审查为「审查记录 + 可见性加固」，**未**把会话状态迁移到连接 EL；迁移需要更大的线程模型
  改造（见 ADR-0001 R7 备注），暂不做。

---

## 4. R8 — 池指标落地

### 新增 SPI

`MetricsManager` 新增：

```java
default void recordPoolMetrics(String poolName, int queueDepth, int activeThreads,
                               long rejectedTotal, long timeoutTotal) {}
```

默认 `NoopMetricsManager` 为空实现，SPI 实现（Micrometer/Prometheus 等）按需覆盖；
向后兼容，不强制现有实现修改。

### 采集点

| 池/队列 | 采集内容 | 位置 |
|---|---|---|
| `auth` / `acl` | 队列深度、活跃线程、累计拒绝、累计超时 | `OffloadExecutor` 提交/完成/拒绝/超时 |
| `jmqx-publish` | 堆积数（含处理中）、处理中线程、Sink 溢出 | `MqttMessageDispatcher` emit / `processWrapper` |
| `jmqx-control` | 同上 | `MqttMessageDispatcher` emit / `processWrapper` |
| `cluster-message` | 待消费深度 | `ScubeClusterRegistry` emit / `ClusterReceiver.onMessageConsumed` |
| `cluster-gossip` | Sink 溢出 | `ScubeClusterRegistry.onGossip`（已有 `recordOverflow`） |

### 语义说明

- `OffloadExecutor` 超时从 `completeOnTimeout` 改为 `orTimeout + exceptionally`，行为仍是返回
  `fallback`，但可观测到 `TimeoutException` 并累计 `timeoutTotal`；底层任务不会被取消（与旧行为一致）。
- `jmqx-publish`/`jmqx-control` 的 `queueDepth` 是「Sink 已接收但尚未处理完」的近似值
  （`pending`），不是 Sink 内部队列的精确深度；`activeThreads` 为当前处理中计数。
- 指标回调在热路径上执行，默认 Noop 实现为空方法，JIT 可内联；自定义实现需保持轻量，
  避免在指标回调内做阻塞 I/O。

### 验证

`OffloadExecutorMetricsTest`：1 线程 + 1 队列 + 50ms 超时，注入慢任务、排队、拒绝，
断言 `recordPoolMetrics` 的 `queueDepth>0`、`rejectedTotal≥1`、`timeoutTotal≥1`，
并验证 `recordDroppedMessage` 被调用。

---

## 5. 相对 ADR-0001 的偏差

| 偏差 | 决议 | 理由 |
|---|---|---|
| 无独立 `cluster-el` | 接受 | ScaleCube 自带 transport；出站已用 `jmqx-cluster` |
| 无 `cluster-ctrl` single | 接受 | CHM 无锁合并足够；single 会引入额外调度/单点 |
| 入站集群回调在 ScaleCube transport 线程 | 接受 | 回调仅 dispatch + CHM 更新，非阻塞 |
| `Interceptor` 仍同步执行 | 接受（R5 契约） | 通过文档约束非阻塞；不强制 offload |
| Auth/ACL 用裸 `ThreadPoolExecutor` | 接受（R10） | 以 R1 回流设计为准，不单独包 Scheduler |
| 无 persist 池 | 产品范围外 | 当前内存存储，磁盘 SPI 出现时再加 |
| QoS0 不旁路 EL | 接受（R6 数据） | 调度开销 ~120ns/条，端到端可忽略 |

### 重新评估触发条件

1. 端到端基准显示 publishOn 开销 > 5% 目标吞吐；
2. `jmqx-publish`/`jmqx-control` 队列深度或拒绝持续 > 0；
3. 集群成员抖动/路由不一致在压测中可复现；
4. 引入磁盘持久化、Raft/leader 或需要严格会话状态机；
5. ScaleCube 提供可注入 transport 线程的扩展点。
