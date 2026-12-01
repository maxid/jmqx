# Plan: 完成 ADR-0001 roadmap 未完成项（R8/R3/R7/R6 + ADR 回写）

- 日期: 2026-12-01
- 来源: `docs/adr/0001-roadmap-schedulers-alignment.md` §7
- 分支: `dev`（当前）
- 目标: 把 roadmap 剩余 5 个未勾选项落地，并在完成后更新 roadmap 勾选与矩阵判定。
- 状态: **Completed（2026-12-01）** — R8/R3/R7/R6 + 偏差回写均已落地，见 ADR-0002。

## 任务

### 1. R8 — Scheduler / Offload 池指标
- 扩展 `MetricsManager`：新增 `recordPoolMetrics(poolName, queueDepth, activeThreads, rejectedTotal, timeoutTotal)`（default no-op，保持 SPI 兼容）。
- `OffloadExecutor`：统计 rejected/timeouts；每次提交、完成、拒绝、超时上报池指标；超时改用可观测的 `orTimeout`（行为仍是 fallback）。
- `MqttMessageDispatcher`：publish/control 各维护 pending 计数，emit/处理时调用 `recordQueueDepth` + `recordPoolMetrics`。
- `ScubeClusterRegistry`：cluster message/gossip 的 pending 与队列深度上报。
- 新增测试：`OffloadExecutorMetricsTest`（慢任务超时、队列满拒绝、指标回调可见）。
- 验收：故障注入下指标可见；默认 Noop 无额外开销。

### 2. R7 — MqttSession 并发亲和审查
- 审查 `MqttSession` 可变字段的写者/读者，给跨线程可见性关键的字段加 `volatile`（status/will/sessionPersistent/keepalive/clientId/username/protocolVersion/connectTime/authTime/isCluster/maxInflightQos2/closeDisposable/connection）。
- 保持 COW/CHM/Atomic 字段现有机制。
- 在 `docs/adr/0002-jmqx-thread-model-decisions.md` 写入字段审查表与结论。

### 3. R3 — 集群 EL/ctrl 决议
- 阅读 `ScubeClusterRegistry` / ScaleCube 线程模型，形成决议：
  - 不注入独立 `cluster-el`（ScaleCube 自带 transport 线程）；
  - 集群扩散回调继续走 `jmqx-cluster` 专用池；
  - 路由表采用 `ConcurrentHashMap` 无锁合并，不引入 `cluster-ctrl` single。
- 写入 0002 ADR（决策 + 偏差接受理由 + 触发重新评估的条件）。

### 4. R6 — 基准报告
- 在 `DispatcherBenchmarkTest` 增加 `DirectPipeline`（调用线程直接处理，模拟 EL 直处理），与 legacy/optimized 对比。
- 运行并记录小包 16B 的吞吐；结合已有 QoS1/QoS2/集群压测数据。
- 结论：保持 publish-io 默认，不启用 QoS0 EL 旁路（除非后续数据反转）。
- 写入 0002 ADR 的「R6 基准」章节。

### 5. ADR 偏差回写 + roadmap 勾选
- 新建 `docs/adr/0002-jmqx-thread-model-decisions.md`，覆盖 R3/R6/R7/R8 决议与偏差。
- 更新 `0001-roadmap-schedulers-alignment.md`：勾选 R8/R3/R7/R6/偏差项，更新矩阵判定与 §8 总结。
- 可选：在 `0001-reactor-schedulers-for-mqtt-broker.md` 增加指向 0002 的链接。

## 验证
- `mvn -pl jmqx-broker test`
- `mvn -pl jmqx-broker -Dtest=MqttNetworkProtocolTest -Djmqx.network.tests=true test`
- `mvn -pl jmqx-client -Dtest='Mqtt3ClientIT,Mqtt5ClientIT,Mqtt3TransportIT,Mqtt5TransportIT' test`
- `DispatcherBenchmarkTest`（含 DirectPipeline）
- 记录关键数字到 0002 ADR。

## 约束
- 不改协议语义、不改变默认调度拓扑（R6 只出数据，不改默认）。
- 指标 SPI 保持向后兼容（全部 default 方法）。
- 不引入新依赖。
