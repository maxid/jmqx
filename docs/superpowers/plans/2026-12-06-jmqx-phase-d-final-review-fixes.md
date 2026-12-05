# jmqx MQTT v5 Phase D 终审修复计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 修复 Phase D 跨模块终审发现的集群属性编解码、扩散顺序、QoS2 接受顺序与诊断属性缺口，使 Phase D 的集群/诊断承诺真正闭环。

**Architecture:** 集群消息改用显式 `PublishProperties` 值对象承载属性（可 Jackson 往返）；集群扩散从 `MessageProxy` 前移到 ACL/协议校验通过后的 `PublishProcessor.processAuthorized` 成功分支；QoS2 的保留写入与 `onPublish` 移到缓存成功之后；所有主动 DISCONNECT/SUBACK 接入 `ReasonProperties`。

**Tech Stack:** Java 17、Netty 4.1.119、Jackson、scalecube、JUnit 5、Maven。

**范围说明:** 本计划是 `2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence.md` 的终审补丁，不改变 Phase D 既有设计目标。

---

## 终审证据（2026-12-06）

- **C1**：`HeapMqttMessage.properties` 直接承载 Netty `MqttProperties`，Jackson 无法反序列化抽象 `MqttProperty`；带任意属性的 v5 PUBLISH 跨节点全部丢失。
- **I1**：`MessageProxy.TailIntercept` 在 `invocation.proceed()`（协议校验/ACL）之前扩散，本地被拒绝的消息仍会跨节点投递。
- **I2**：`PublishProcessor.processAuthorized` 在 QoS2 `cacheQos2Msg` 之前写保留消息并触发 `onPublish`；配额拒绝后保留态与 ACK 不一致。
- **I3**：Netty `MqttProperties.isEmpty()` 忽略 User Property；`reasonStringEnabled=false` 时 `serverUserProperties` 被丢弃。
- **I4**：主动 DISCONNECT 与 SUBACK 未接入诊断属性。

---

## Task 14: 集群属性模型与 Jackson 往返

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/HeapMqttMessage.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/PublishProperties.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/interceptor/MessageProxy.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java`
- Create: `jmqx-cluster/src/test/java/plus/jmqx/broker/cluster/ClusterMessageCodecTest.java`

- [x] **Step 1: 写失败测试**

用 `DefaultObjectMapper` + `JacksonMessageCodec` 往返 `ClusterMessage`（内含 `HeapMqttMessage`），覆盖空属性、Payload Format、Content Type、Response Topic、Correlation Data、重复且有序 User Property、绝对过期时间；断言往返后字段一致、User Property 顺序与重复保留、`expiryAtMillis` 一致。

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-cluster -Dtest=ClusterMessageCodecTest test`
Expected: 反序列化失败（当前 `HeapMqttMessage.properties` 为 `MqttProperties`）。

- [x] **Step 3: 改为 `PublishProperties` 并加 Jackson 构造器**

- `HeapMqttMessage.properties` 类型改为 `PublishProperties`。
- `PublishProperties` 构造器加 `@JsonCreator` 与逐参数 `@JsonProperty`（字段名：payloadFormat/contentType/responseTopic/correlationData/userProperties/expiryAtMillis/subscriptionIdentifiers）。
- `MessageProxy.clusterMessage` 改为 `PublishProperties.fromPublish(publishMessage, timestamp > 0 ? timestamp : System.currentTimeMillis()).withSubscriptionIdentifiers(List.of())`（集群消息不携带发布端 SID）。
- `ClusterReceiver.getMqttMessage` 用 `message.getProperties() == null ? MqttProperties.NO_PROPERTIES : message.getProperties().toDeliveryProperties(System.currentTimeMillis(), null)` 重建下发属性。

- [x] **Step 4: 运行测试**

Run: `mvn -pl jmqx-cluster -Dtest=ClusterMessageCodecTest test`
Expected: 通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/HeapMqttMessage.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/PublishProperties.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/interceptor/MessageProxy.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java \
        jmqx-cluster/src/test/java/plus/jmqx/broker/cluster/ClusterMessageCodecTest.java
git commit -m "fix(v5): 集群消息改用可序列化的 PublishProperties"
```

---

## Task 15: 集群扩散前移到授权之后，QoS2 接受顺序修正

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/interceptor/MessageProxy.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java`

- [x] **Step 1: 写失败测试**

- 非法 Response Topic 的 v5 PUBLISH 经 `process` 后，假 `ClusterRegistry` 未收到 spread。
- ACL 拒绝的发布未 spread。
- 合法发布恰好 spread 一次；定向发布使用 `PUBLISH_TARGET`。
- QoS2 配额失败时不写保留消息、不触发 `onPublish`、不 spread；QoS2 缓存成功后才写保留并 spread。

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest test`
Expected: spread/保留顺序断言失败。

- [x] **Step 3: 实现**

- 删除 `MessageProxy.TailIntercept` 的 PUBLISH 扩散逻辑（保留拦截器链其他行为；如无其他职责可移除该类）。
- 在 `PublishProcessor` 增加 `spreadCluster(wrapper, message, session, context, publishProperties)`：条件为集群启用、`!Boolean.TRUE.equals(wrapper.getClustered())`、`!Boolean.TRUE.equals(session.getIsCluster())`；构造 `HeapMqttMessage`（properties 用 `publishProperties.withSubscriptionIdentifiers(List.of())`），定向时事件为 `PUBLISH_TARGET` 并设置目标 clientId。
- 抽取 `acceptPublish(wrapper, message, session, context, publishProperties)`：非集群来源时触发 `onPublish`；`retain` 时保存 `RetainMessage`。
- `processAuthorized` 成功分支顺序：
  - 定向：ACL 通过 → `spreadCluster` → 本地 `send`。
  - 集群来源：`acceptPublish` → 本地 `send`（不再扩散）。
  - QoS0/QoS1：`acceptPublish` → `spreadCluster` → 本地 fan-out → ACK。
  - QoS2：`cacheQos2Msg` 成功 → `acceptPublish` → `spreadCluster` → PUBREC；失败分支不得调用 `acceptPublish`/`spreadCluster`，并补 `qos2_quota_exceeded` 指标（v5 与 v3 一致）。

- [x] **Step 4: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest='PublishProcessorTest,CommonProcessorTest' test`
Expected: 通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/interceptor/MessageProxy.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java
git commit -m "fix(v5): 集群扩散后移到授权与配额校验之后"
```

---

## Task 16: 诊断属性缺口（DISCONNECT/SUBACK/ReasonProperties）

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/ReasonProperties.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Test: `ReasonPropertiesTest`、`PublishProcessorTest`、`SubscribeProcessorTest`、`DefaultSessionManagerTest`（按现有测试类名调整）

- [x] **Step 1: 写失败测试**

- `reasonStringEnabled=false` + `serverUserProperties` 非空：错误 ACK 仍带 User Property。
- v5 主动 DISCONNECT（协议错误、QoS 不支持、Receive Maximum 超限、非法 Response Topic QoS0、decode 失败、Topic Alias 非法、takeover）带 Reason String/User Property，且不受 Request Problem Information 限制。
- SUBACK 拒绝码 0x87 带诊断；RPI=0 时 SUBACK 诊断被抑制。
- `ReasonProperties` 成功路径/v3 仍返回空。

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest='ReasonPropertiesTest,PublishProcessorTest,SubscribeProcessorTest,DefaultSessionManagerTest' test`
Expected: 新增断言失败。

- [x] **Step 3: 实现**

- `ReasonProperties.buildInternal` 的空判断改为 `properties.listAll().isEmpty()`（User Property 在 `listAll()` 中可见）。
- 主动 DISCONNECT：使用 `ReasonProperties.buildAlways(protocolVersion, reasonCode & 0xFF, config)` 构造后调用 `connection.closeWithDisconnect(code, properties)`；覆盖 `PublishProcessor` 4 处、`SubscribeProcessor` 非法 SID、`MqttReceiveContext` decode/alias、`DefaultSessionManager` takeover。无配置上下文时传 null（仍按默认文案生成）。
- SUBACK：`SubscribeProcessor` 用 `ReasonProperties.build(connection, version, denyReasonCode & 0xFF, config)`，调用 `MqttMessageBuilder.subAckMessage(messageId, codes, properties)`；RPI=0 时自动抑制。

- [x] **Step 4: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest='ReasonPropertiesTest,PublishProcessorTest,SubscribeProcessorTest,DefaultSessionManagerTest,MqttMessageBuilderTest' test`
Expected: 通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/ReasonProperties.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/ReasonPropertiesTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessorTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java
git commit -m "fix(v5): 补齐 DISCONNECT 与 SUBACK 诊断属性"
```

---

## Task 17: 终审回归与文档同步

**Files:**
- Modify: `jmqx-broker/README.md`
- Modify: `docs/superpowers/specs/2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence-design.md`
- Modify: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`
- Modify: `docs/superpowers/plans/2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence.md`
- Modify: 本文件（勾选 Task 14–17）

- [x] **Step 1: 回归**

```bash
mvn -pl jmqx-broker test
mvn -pl jmqx-broker -Djmqx.network.tests=true test
mvn -pl jmqx-broker -Djmqx.integration.tests=true test
mvn -pl jmqx-client -am -Djmqx.integration.tests=true test
mvn -pl jmqx-client -Dtest='*IT' test
mvn -pl jmqx-cluster test
```

- [x] **Step 2: 基准（可选）**

若改动只涉及集群/控制包路径，可不重跑；若 `PublishProcessor` 热路径有明显变化，重跑 `MqttLoadBenchmarkTest` 3 次确认 ≥90% 基线。

- [x] **Step 3: 文档**

- README：补充集群 PUBLISH 属性完整往返；DISCONNECT/SUBACK 诊断；QoS2 保留写入顺序。
- 设计文档：§5.6 集群属性改为 `PublishProperties` 序列化；§6.4 标注 DISCONNECT/SUBACK 已接入；§11 更新残余（如集群节点时钟偏差）。
- 路线图：Phase D 验收补一句“终审修复已回归”。
- 原 Phase D 计划：在 Task 13 后追加终审修复说明。
- 勾选本计划 Task 14–17。

- [x] **Step 4: 提交**

```bash
git add jmqx-broker/README.md \
        docs/superpowers/specs/2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence-design.md \
        docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md \
        docs/superpowers/plans/2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence.md \
        docs/superpowers/plans/2026-12-06-jmqx-phase-d-final-review-fixes.md
git commit -m "docs(v5): Phase D 终审修复验收完成"
```

---

## 实际提交

- Task 14：`99ddd02`（集群消息改用可序列化的 `PublishProperties`）、`645366f`（修正集群过期时间基准与序列化可见性）
- Task 15：`88ea2ee`（集群扩散后移到授权与配额校验之后）、`c1aca0f`（修正服务端 API 发布的集群扩散）
- Task 16：`284aaea`（补齐 DISCONNECT 与 SUBACK 诊断属性）
- Task 17：文档提交 `docs(v5): Phase D 终审修复验收完成`（本文件、README、设计文档、路线图、原 Phase D 计划）
