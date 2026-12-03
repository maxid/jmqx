# MQTT v5 Phase A 遗留加固实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 关闭 Phase A 最终审查记录的 12 条非阻塞遗留与设计 §11 唯一未验收项（PUBLISH 吞吐不回退），不引入新特性。

**Architecture:** 全部改动限定在 `jmqx-broker`（基准对比会临时使用只读 worktree）。按“同步记录 DISCONNECT 意图 → 离线补发原子回填 → 指标配对与事件元数据 → source 局部修复与 Close 广播顺序 → 资源释放 → 集成回归与基准”的顺序推进，每个 Task 独立可测、独立提交。

**Tech Stack:** JDK 17、Netty 4.1.119、reactor-netty、Project Reactor、Lombok、JUnit 5。

**Spec:** `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`

**前置状态:** Phase A 已实现，`0a37c90..26455f6`；遗留清单见 `2026-12-02-jmqx-mqtt5-session-lifecycle.md` Task 13 开头。

**状态:** 已完成（2026-12-03），代码提交 `8571ec5..6e962cd`（dev，未推送）。验证：broker 单元 136/0（34 skipped）、网络 27/0、client IT 41/0、Bootstrap IT 4/0；吞吐对比见 Task H6 实测结果。

**实现说明:** 本计划是执行前草案，审查过程中 API 有演进：H2 最终拆为 `submit` / `write` / `tryWrite`，H3 方法名为 `tryIncrementConnections`，H5 用 `runQuietly` 统一异常隔离，H6 集成用例最终采用 predecessor + successor takeover 场景。以 `8571ec5..6e962cd` 的代码为准。

---

## 范围

覆盖遗留：1、2、3、4、5、6、8、9、11、12，以及设计 §11 吞吐验收。

不覆盖：
- 遗留 7（`CommonProcessor` 来源连接）已在 `e2017f0` 修复。
- 遗留 10（集群 Close 与 CONNACK 的极窄窗口）只做顺序改善（CONNACK 先入队、Close 广播后置），不引入 generation 级协议屏障；残余窗口记录在设计文档。
- B–F 阶段（能力协商/订阅选项/诊断/共享订阅/增强认证）。

---

## Task H1: DISCONNECT 意图同步记录（遗留 8）

**问题:** DISCONNECT 报文的处理在 control 线程异步执行，而客户端 `write + close` 后 TCP 关闭事件可能先触发 `onDispose → detach(NETWORK_CLOSED)`，导致 0x00 仍发布 Will。

**修复:** 在入站事件循环上同步记录 DISCONNECT 意图到 `MqttConnection`；`DefaultSessionManager.detach` 在锁内按意图结算（清 Will / 应用 expiry override / 选择 DetachReason）。

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttDisconnectInfo.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SessionLifecycleTest.java`

- [x] **Step 1: 写失败单测**

在 `DefaultSessionManagerTest` 增加：

```java
@Test
void recordedCleanDisconnectSuppressesWillOnNetworkClose() {
    DefaultSessionManager manager = manager(config());
    try {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = manager.connect(connection, request("c-intent-clean", false, 30)).session();
        session.setWill(MqttSession.Will.builder()
                .willTopic("w/intent").willMessage(new byte[]{1})
                .mqttQoS(MqttQoS.AT_MOST_ONCE).delaySeconds(5).build());

        connection.recordDisconnect(new MqttDisconnectInfo((byte) 0x00, null));
        manager.detach(connection);

        assertEquals(SessionStatus.OFFLINE, session.getStatus());
        assertNull(session.getWill());
        assertEquals(0, session.getWillAt());
    } finally {
        manager.shutdown();
    }
}

@Test
void recordedWillDisconnectKeepsDelayedWillOnNetworkClose() {
    DefaultSessionManager manager = manager(config());
    try {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = manager.connect(connection, request("c-intent-will", false, 30)).session();
        MqttSession.Will will = MqttSession.Will.builder()
                .willTopic("w/intent-will").willMessage(new byte[]{1})
                .mqttQoS(MqttQoS.AT_MOST_ONCE).delaySeconds(5).build();
        session.setWill(will);

        connection.recordDisconnect(new MqttDisconnectInfo((byte) 0x04, null));
        manager.detach(connection);

        assertEquals(SessionStatus.OFFLINE, session.getStatus());
        assertSame(will, session.getWill());
        assertTrue(session.getWillAt() > System.currentTimeMillis());
    } finally {
        manager.shutdown();
    }
}

@Test
void recordedDisconnectAppliesExpiryOverrideOnNetworkClose() {
    DefaultSessionManager manager = manager(config());
    try {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = manager.connect(connection, request("c-intent-expiry", false, 30)).session();

        connection.recordDisconnect(new MqttDisconnectInfo((byte) 0x00, 60L));
        manager.detach(connection);

        assertEquals(60L, session.getSessionExpiryInterval());
        assertTrue(session.isSessionPersistent());
    } finally {
        manager.shutdown();
    }
}
```

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest test`
Expected: 编译失败（`MqttDisconnectInfo` / `recordDisconnect` 不存在）。

- [x] **Step 3: 新增 `MqttDisconnectInfo`**

```java
package plus.jmqx.broker.mqtt.channel;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;

/**
 * DISCONNECT 报文意图（原因码与会话过期覆盖）
 *
 * @param reasonCode            DISCONNECT 原因码
 * @param sessionExpiryOverride DISCONNECT 中的 Session Expiry（可空）
 * @author maxid
 * @since 2026/12/3
 */
public record MqttDisconnectInfo(byte reasonCode, Long sessionExpiryOverride) {

    /**
     * 从 DISCONNECT 报文解析意图
     *
     * @param message DISCONNECT 报文
     * @return 意图
     */
    public static MqttDisconnectInfo from(MqttMessage message) {
        byte reasonCode = 0x00;
        MqttProperties properties = MqttProperties.NO_PROPERTIES;
        Object header = message.variableHeader();
        if (header instanceof MqttReasonCodeAndPropertiesVariableHeader h) {
            reasonCode = h.reasonCode();
            properties = h.properties();
        }
        Long expiry = MqttPropertiesUtils.getUnsignedInt(
                properties, MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL);
        return new MqttDisconnectInfo(reasonCode, expiry);
    }
}
```

- [x] **Step 4: `MqttConnection` 记录意图并新增取消延迟关闭**

字段与访问器：

```java
private volatile MqttDisconnectInfo disconnectInfo;

/**
 * 记录入站 DISCONNECT 意图（事件循环线程调用，先于异步 control 处理）
 *
 * @param info 意图
 */
public void recordDisconnect(MqttDisconnectInfo info) {
    this.disconnectInfo = info;
}

/**
 * 已记录的 DISCONNECT 意图
 *
 * @return 意图；未收到 DISCONNECT 时为 null
 */
public MqttDisconnectInfo disconnectInfo() {
    return disconnectInfo;
}

/**
 * 取消 pre-auth 阶段的延迟关闭任务
 */
public void cancelDelayClose() {
    Disposable close = closeDisposable;
    if (close != null && !close.isDisposed()) {
        close.dispose();
    }
}
```

`close()` 开头复用 `cancelDelayClose()`。

- [x] **Step 5: `MqttReceiveContext.apply` 同步记录**

在 `apply(MqttConnection)` 的入站订阅回调中，`isCurrent` 检查之后、`accept` 之前：

```java
if (mqttMessage.fixedHeader().messageType() == MqttMessageType.DISCONNECT) {
    connection.recordDisconnect(MqttDisconnectInfo.from(mqttMessage));
}
```

补 import：`MqttDisconnectInfo`。

- [x] **Step 6: `CommonProcessor` 复用解析**

```java
case DISCONNECT:
    MqttDisconnectInfo info = MqttDisconnectInfo.from(message);
    byte reasonCode = info.reasonCode();
    Long expiryOverride = info.sessionExpiryOverride();
    // 使用来源连接：迟到的 DISCONNECT 不能关闭 takeover 后的新连接
    ...
```

删除不再使用的 `MqttProperties` / `MqttReasonCodeAndPropertiesVariableHeader` / `MqttPropertiesUtils` import。

- [x] **Step 7: `DefaultSessionManager` 锁内结算意图**

`detach` 改为：

```java
@Override
public void detach(MqttConnection connection) {
    if (connection == null) {
        return;
    }
    MqttSession session = connection.currentSession();
    if (session == null || session.getClientId() == null) {
        connection.close();
        return;
    }
    ReentrantLock lock = lock(session.getClientId());
    lock.lock();
    try {
        if (session.getMqttConnection() != connection) {
            return;
        }
        MqttDisconnectInfo info = connection.disconnectInfo();
        if (info != null) {
            applyDisconnectIntent(session, info);
            detachInternal(session, info.reasonCode() == 0x00
                    ? DetachReason.NORMAL_DISCONNECT : DetachReason.DISCONNECT_WITH_WILL);
        } else {
            detachInternal(session, DetachReason.NETWORK_CLOSED);
        }
    } finally {
        lock.unlock();
    }
}
```

新增私有方法，并让 `disconnect` 复用 expiry 逻辑：

```java
private void applyDisconnectIntent(MqttSession session, MqttDisconnectInfo info) {
    if (info.reasonCode() == 0x00) {
        session.setWill(null);
        session.setWillAt(0);
    }
    applyExpiryOverride(session, info.sessionExpiryOverride());
}

private void applyExpiryOverride(MqttSession session, Long sessionExpiryOverride) {
    if (sessionExpiryOverride == null) {
        return;
    }
    if (session.getConnectSessionExpiry() == 0 && sessionExpiryOverride > 0) {
        log.warn("invalid DISCONNECT session expiry for [{}]: CONNECT had 0", session.getClientId());
        return;
    }
    session.setSessionExpiryInterval(capExpiry(session.getProtocolVersion(), sessionExpiryOverride));
    session.setSessionPersistent(session.getSessionExpiryInterval() > 0);
}
```

`disconnect(...)` 中原来的 expiry 分支替换为 `applyExpiryOverride(session, sessionExpiryOverride);`。

- [x] **Step 8: 运行单测**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest test`
Expected: PASS。

- [x] **Step 9: 网络回归**

在 `Mqtt5SessionLifecycleTest` 增加：

```java
@Test
void disconnectThenImmediateCloseSuppressesWill() throws Exception {
    MqttConfiguration config = config(randomPort());
    Bootstrap bootstrap = start(config);
    String clientId = "will-disconnect-" + UUID.randomUUID();
    try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
         RawMqttClient publisher = new RawMqttClient(config.getPort())) {
        subscriber.connect(MqttVersion.MQTT_5, "sub-" + clientId, true, 0, null);
        subscriber.subscribe("will/close", MqttQoS.AT_MOST_ONCE);

        assertAccepted(publisher.connect(MqttVersion.MQTT_5, clientId, true, 30,
                new RawMqttClient.WillSpec("will/close", "bye", MqttQoS.AT_MOST_ONCE,
                        false, 5, null, null, null)));
        // writeAndFlush 完成后立即断开：服务端必须按 DISCONNECT 0x00 处理
        publisher.disconnect((byte) 0x00);

        assertNull(subscriber.awaitPublish("will/close", Duration.ofSeconds(2)));
    } finally {
        bootstrap.shutdown();
    }
}
```

- [x] **Step 10: 运行网络测试**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test`
Expected: PASS。

- [x] **Step 11: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttDisconnectInfo.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SessionLifecycleTest.java
git commit -m "fix(v5): 同步记录 DISCONNECT 意图，消除关闭竞态下的误发 Will"
```

---

## Task H2: 离线补发原子回填（遗留 1、2）

**修复:**
1. `MqttConnection.write` / `MqttSession.write` 返回是否已提交写出；未提交时释放消息。
2. `sendOfflineMessage` 在写失败或失去归属时，把当前索引起的尾部交给 `SessionManager.requeue`。
3. `DefaultSessionManager.requeue` 在 clientId 分段锁内复核 `sessionRegistry.get(clientId) == session`，与 cleanStart destroy 串行化。

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/SessionManager.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionStateTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`

- [x] **Step 1: 写失败测试**

`MqttConnectionStateTest`：

```java
@Test
void writeReturnsFalseAfterSessionDetached() {
    MqttConnection connection = MqttConnection.init(null, null);
    connection.detachSession();
    assertFalse(connection.write(MqttMessageBuilder.pongMessage(), false));
}
```

`DefaultSessionManagerTest`（需要 import `java.util.List`）：

```java
@Test
void requeueStoresTailForCurrentSession() {
    DefaultMessageRegistry messages = new DefaultMessageRegistry();
    DefaultSessionManager manager = new DefaultSessionManager(config(), new DefaultSessionRegistry(),
            new DefaultTopicRegistry(), messages, null, session -> {
    });
    try {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = manager.connect(connection, request("c-requeue", false, 30)).session();
        manager.detach(connection);

        SessionMessage message = SessionMessage.builder()
                .clientId("c-requeue").topic("t").qos(1).body(new byte[]{1}).build();
        manager.requeue(session, List.of(message));

        assertEquals(1, messages.getSessionMessage("c-requeue").size());
    } finally {
        manager.shutdown();
    }
}

@Test
void requeueDropsTailAfterCleanStartReplacement() {
    DefaultMessageRegistry messages = new DefaultMessageRegistry();
    DefaultSessionRegistry registry = new DefaultSessionRegistry();
    DefaultSessionManager manager = new DefaultSessionManager(config(), registry,
            new DefaultTopicRegistry(), messages, null, session -> {
    });
    try {
        MqttConnection first = MqttConnection.init(null, null);
        MqttSession old = manager.connect(first, request("c-requeue-clean", false, 30)).session();

        MqttConnection second = MqttConnection.init(null, null);
        manager.connect(second, request("c-requeue-clean", true, 30));

        manager.requeue(old, List.of(SessionMessage.builder()
                .clientId("c-requeue-clean").topic("t").qos(1).body(new byte[]{1}).build()));

        assertTrue(messages.getSessionMessage("c-requeue-clean").isEmpty());
    } finally {
        manager.shutdown();
    }
}
```

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttConnectionStateTest,DefaultSessionManagerTest test`
Expected: 编译失败（`write` 返回 void、`requeue` 不存在）。

- [x] **Step 3: `MqttConnection.write` 返回 boolean**

```java
public boolean write(MqttMessage mqttMessage, boolean retry) {
    MqttSession current = this.session;
    if (current == null) {
        MessageUtils.safeRelease(mqttMessage);
        return false;
    }
    if (Boolean.TRUE.equals(current.getIsCluster()) && !current.active()) {
        MessageUtils.safeRelease(mqttMessage);
        return false;
    }
    if (retry) {
        MqttMessage reply = getReplyMqttMessage(mqttMessage);
        Runnable runnable = () -> writeMono(reply);
        Runnable cleaner = () -> MessageUtils.safeRelease(reply);
        Ack ack = new RetryAck(current.generateId(reply.fixedHeader().messageType(), getMessageId(reply)),
                5, 5, runnable, timeAckManager, cleaner);
        ack.start();
        return writeMono(mqttMessage);
    }
    return writeMono(mqttMessage);
}

private boolean writeMono(MqttMessage mqttMessage) {
    if (connection == null) {
        MessageUtils.safeRelease(mqttMessage);
        return false;
    }
    if (connection.channel().isActive() && connection.channel().isWritable()) {
        connection.outbound().sendObject(Mono.just(mqttMessage)).then().subscribe();
        return true;
    }
    MessageUtils.safeRelease(mqttMessage);
    return false;
}
```

说明：`retry` 路径仍先注册重试，返回值仅表示首包是否已提交；调用方忽略返回值时行为不变。

- [x] **Step 4: `MqttSession.write` 返回 boolean**

```java
public boolean write(MqttMessage mqttMessage, boolean retry) {
    MqttConnection current = this.mqttConnection;
    if (current == null) {
        MessageUtils.safeRelease(mqttMessage);
        return false;
    }
    return current.write(mqttMessage, retry);
}
```

- [x] **Step 5: `SessionManager.requeue` SPI**

```java
/**
 * 回填离线补发未写出的尾部消息
 * <p>
 * 实现必须在替换会话映射的同一临界区内复核 {@code registry.get(clientId) == session}，
 * 避免 cleanStart 后污染新会话队列。
 *
 * @param session  原会话
 * @param messages 未写出的尾部（按原顺序）
 */
default void requeue(MqttSession session, List<SessionMessage> messages) {
}
```

补 import `java.util.List` 与 `SessionMessage`。

`DefaultSessionManager` 实现：

```java
@Override
public void requeue(MqttSession session, List<SessionMessage> messages) {
    if (session == null || session.getClientId() == null || messages == null || messages.isEmpty()) {
        return;
    }
    ReentrantLock lock = lock(session.getClientId());
    lock.lock();
    try {
        if (sessionRegistry.get(session.getClientId()) != session) {
            return;
        }
        for (SessionMessage message : messages) {
            messageRegistry.saveSessionMessage(message);
        }
    } finally {
        lock.unlock();
    }
}
```

- [x] **Step 6: `sendOfflineMessage` 使用返回值与回填**

```java
private void sendOfflineMessage(SessionManager sessionManager, MessageRegistry messageRegistry,
                                MqttSession session, MqttConnection connection) {
    List<SessionMessage> messages = messageRegistry.getSessionMessage(session.getClientId());
    if (messages == null || messages.isEmpty()) {
        return;
    }
    int index = 0;
    for (; index < messages.size(); index++) {
        if (!connection.isCurrent(session)) {
            break;
        }
        SessionMessage message = messages.get(index);
        if (!connection.write(message.toPublishMessage(session), message.getQos() > 0)) {
            break;
        }
    }
    if (index < messages.size()) {
        sessionManager.requeue(session, messages.subList(index, messages.size()));
    }
}
```

`ok(...)` 调用改为：

```java
sendOfflineMessage(context.getSessionManager(), context.getMessageRegistry(), session, connection);
```

删除不再使用的 `SessionRegistry` 参数与 `saveSessionMessage` 回填循环。

- [x] **Step 7: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest,MqttConnectionStateTest,ConnectProcessorTest test`
Expected: PASS。

- [x] **Step 8: 网络回归**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test`
Expected: PASS（覆盖离线补发与 cleanStart 队列清理）。

- [x] **Step 9: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/SessionManager.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionStateTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java
git commit -m "fix(v5): 离线补发按写结果原子回填尾部消息"
```

---

## Task H3: 连接计数配对与拒绝事件元数据（遗留 4、5）

**修复:**
1. `MqttSession` 增加 `connectionCounted`，只有成功 `incrementConnections` 后才允许 `decrementConnections`。
2. `dispatchConnectionLost` 接收提前捕获的 clientId/username，避免异步续作读取被接管会话的新元数据。

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java`

- [x] **Step 1: 写失败测试**

`DefaultSessionManagerTest`：

```java
@Test
void detachClearsConnectionCountedFlag() {
    DefaultSessionManager manager = manager(config());
    try {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = manager.connect(connection, request("c-counted", false, 30)).session();
        session.setConnectionCounted(true);

        manager.detach(connection);

        assertFalse(session.isConnectionCounted());
    } finally {
        manager.shutdown();
    }
}
```

`ConnectProcessorTest`：

```java
@Test
void connectionLostMessageUsesCapturedMetadata() {
    ConnectionLostMessage message = ConnectProcessor.connectionLostMessage(
            "captured-client", "captured-user", SessionStatus.AUTH_FAILED);

    assertEquals("captured-client", message.getClientId());
    assertEquals("captured-user", message.getUsername());
    assertEquals(SessionStatus.AUTH_FAILED, message.getStatus());
}
```

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest,ConnectProcessorTest test`
Expected: 编译失败。

- [x] **Step 3: `MqttSession` 新增字段**

```java
/**
 * 当前绑定连接是否已计入连接数指标（成功递增后置位，递减后清零）
 */
private volatile boolean connectionCounted;
```

- [x] **Step 4: `ConnectProcessor` 计数与事件元数据**

计数：

```java
boolean counted = incrementConnectionsSafely();
if (counted) {
    session.setConnectionCounted(true);
}
```

```java
private boolean incrementConnectionsSafely() {
    try {
        MetricsManagerHolder.get().incrementConnections();
        return true;
    } catch (Exception e) {
        log.warn("increment connections metric failed", e);
        return false;
    }
}
```

事件元数据：`process` 入口捕获

```java
String eventClientId = session.getClientId();
String eventUsername = payload.userName() != null ? payload.userName() : session.getUsername();
```

所有 `dispatchConnectionLost(session, context, status)` 调用改为
`dispatchConnectionLost(eventClientId, eventUsername, context, status)`。

```java
private void dispatchConnectionLost(String clientId, String username,
                                    MqttReceiveContext context, SessionStatus status) {
    ConnectionLostMessage message = connectionLostMessage(clientId, username, status);
    context.dispatch(d -> d.onConnectionLost(message)
            .subscribeOn(contextHolder().getDispatchScheduler())
            .subscribe());
}

static ConnectionLostMessage connectionLostMessage(String clientId, String username, SessionStatus status) {
    return ConnectionLostMessage.builder()
            .clientId(clientId)
            .username(username)
            .status(status)
            .build();
}
```

- [x] **Step 5: `DefaultSessionManager` 条件递减**

将三处 `decrementConnectionsSafely()` 改为 `decrementConnectionsSafely(session)`：

```java
private void decrementConnectionsSafely(MqttSession session) {
    if (session == null || !session.isConnectionCounted()) {
        return;
    }
    session.setConnectionCounted(false);
    try {
        MetricsManagerHolder.get().decrementConnections();
    } catch (Exception e) {
        log.warn("decrement connections metric failed", e);
    }
}
```

- [x] **Step 6: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest,ConnectProcessorTest test`
Expected: PASS。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java
git commit -m "fix(v5): 配对连接计数并固定拒绝事件元数据"
```

---

## Task H4: source 取消定时器、Close 广播顺序与守卫、弱单测加强（遗留 3、10、11、12）

**修复:**
1. `doAfterAuthenticated` 的 pre-auth 定时器取消作用于 `source`，不再作用于共享会话。
2. Close 广播从 CONNACK 之前移到 CONNACK 入队之后，并加 `clusterConfig.isEnabled() && source.isCurrent(session)` 守卫（改善遗留 10 的窗口）。
3. `reconnectAfterExpiryPublishesDueWillAndDestroys` 改为真实发布捕获并改名。

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`

- [x] **Step 1: 写失败测试**

`ConnectProcessorTest`：

```java
@Test
void closeBroadcastRequiresEnabledClusterAndCurrentConnection() {
    MqttConfiguration config = new MqttConfiguration();
    MqttConnection connection = MqttConnection.init(null, null);
    MqttSession session = connection.currentSession();

    assertFalse(ConnectProcessor.shouldBroadcastClose(config, connection, session));

    config.getClusterConfig().setEnabled(true);
    assertTrue(ConnectProcessor.shouldBroadcastClose(config, connection, session));

    connection.markSuperseded();
    assertFalse(ConnectProcessor.shouldBroadcastClose(config, connection, session));
}
```

`DefaultSessionManagerTest` 替换原 `reconnectAfterExpiryPublishesDueWillAndDestroys`：

```java
@Test
void reconnectAfterExpiredSessionPublishesDueWill() {
    MqttConfiguration config = config();
    config.setSessionExpirySweepIntervalMillis(60_000L);
    DefaultTopicRegistry topics = new DefaultTopicRegistry();
    DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
            topics, new DefaultMessageRegistry(), null, session -> {
    });
    List<MqttMessage> captured = new ArrayList<>();
    MqttSession subscriber = new MqttSession() {
        @Override
        public boolean write(MqttMessage message, boolean retry) {
            captured.add(message);
            return true;
        }
    };
    subscriber.setClientId("sub-exp-will");
    subscriber.setStatus(SessionStatus.ONLINE);
    subscriber.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
    topics.registrySubscribeTopic("w/expired", subscriber, MqttQoS.AT_MOST_ONCE);
    try {
        MqttConnection first = MqttConnection.init(null, null);
        MqttSession old = manager.connect(first, request("c-exp-will", false, 1)).session();
        old.setWill(MqttSession.Will.builder()
                .willTopic("w/expired")
                .willMessage(new byte[]{1})
                .mqttQoS(MqttQoS.AT_MOST_ONCE)
                .delaySeconds(5)
                .build());
        old.setStatus(SessionStatus.ONLINE);
        manager.detach(first);
        old.setExpireAt(System.currentTimeMillis() - 1);

        MqttConnection second = MqttConnection.init(null, null);
        ConnectResult result = manager.connect(second, request("c-exp-will", false, 30));

        assertFalse(result.sessionPresent());
        assertEquals(SessionStatus.DESTROYED, old.getStatus());
        assertEquals(1, captured.size());
        MqttPublishMessage publish = (MqttPublishMessage) captured.get(0);
        assertEquals("w/expired", publish.variableHeader().topicName());
        assertEquals(1, publish.payload().readableBytes());
    } finally {
        manager.shutdown();
    }
}
```

补 import：`io.netty.handler.codec.mqtt.MqttMessage`、`MqttPublishMessage`、`java.util.ArrayList`、`java.util.List`。

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorTest,DefaultSessionManagerTest test`
Expected: 编译失败（`shouldBroadcastClose` 不存在、`write` 签名不匹配）。

- [x] **Step 3: `doAfterAuthenticated` 改为 source 取消定时器**

```java
if (source != null) {
    source.cancelDelayClose();
} else {
    placeholder.disposableClose();
}
```

`MqttSession.disposableClose()` 内部改为 `current.cancelDelayClose();`（保持兼容入口）。

- [x] **Step 4: `shouldBroadcastClose` 与广播位置**

```java
static boolean shouldBroadcastClose(MqttConfiguration config, MqttConnection source, MqttSession session) {
    return config != null && config.getClusterConfig() != null
            && config.getClusterConfig().isEnabled()
            && source != null && source.isCurrent(session);
}
```

从 `doAfterAuthenticated` 删除：

```java
CloseMqttMessage closeMqttMessage = new CloseMqttMessage();
closeMqttMessage.setClientId(clientId);
SchedulerTasks.subscribeOnCluster(...).subscribe();
```

在 `ok(...)` 中，CONNACK 写出并通过 `isCurrent` 检查之后、`sendOfflineMessage` 之前：

```java
if (shouldBroadcastClose(context.getConfiguration(), connection, session)) {
    CloseMqttMessage closeMqttMessage = new CloseMqttMessage();
    closeMqttMessage.setClientId(session.getClientId());
    SchedulerTasks.subscribeOnCluster(contextHolder(),
                    context.getClusterRegistry().spreadPublishMessage(new ClusterMessage(closeMqttMessage)))
            .subscribe();
}
```

- [x] **Step 5: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorTest,DefaultSessionManagerTest test`
Expected: PASS。

- [x] **Step 6: 全量网络回归**

Run: `mvn -pl jmqx-broker -Dtest=MqttNetworkProtocolTest,Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test`
Expected: PASS。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java
git commit -m "fix(v5): 按来源连接取消 pre-auth 定时器并后置集群 Close 广播"
```

---

## Task H5: 上下文与传输资源释放（遗留 9）

**修复:** `shutdown()` 释放 auth/acl offload 池、cluster、TimeAckManager、traffic handler、LoopResources、四个 Reactor scheduler；`MqttTransport.dispose()` 移除 JVM shutdown hook。

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/concurrent/OffloadExecutor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/AuthExecutor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/acl/AclExecutor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/traffic/TrafficHandlerLoader.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/traffic/impl/CacheTrafficHandlerLoader.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/AbstractReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/transport/impl/MqttTransport.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/Bootstrap.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/BootstrapLifecycleTest.java`

- [x] **Step 1: 写失败测试**

`BootstrapLifecycleTest` 增加：

```java
@Test
void shutdownReleasesBrokerThreads() throws Exception {
    Set<Thread> before = Thread.getAllStackTraces().keySet();
    MqttConfiguration config = new MqttConfiguration();
    config.setSslEnable(false);
    config.setPort(randomPort());
    config.setSecurePort(-1);
    config.setWebsocketPort(-1);
    config.setWebsocketSecurePort(-1);
    config.getClusterConfig().setNamespace("jmqx-shutdown-" + UUID.randomUUID());

    Bootstrap bootstrap = new Bootstrap(config);
    bootstrap.start().block(Duration.ofSeconds(10));
    bootstrap.shutdown();

    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    List<Thread> leaked;
    do {
        leaked = Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> !before.contains(thread) && thread.isAlive())
                .filter(thread -> {
                    String name = thread.getName();
                    return name.startsWith("jmqx-event-loop") || name.startsWith("jmqx-publish")
                            || name.startsWith("jmqx-control") || name.startsWith("jmqx-dispatch")
                            || name.startsWith("jmqx-cluster") || name.startsWith("jmqx-auth-io-")
                            || name.startsWith("jmqx-acl-io-");
                })
                .toList();
        if (leaked.isEmpty()) {
            return;
        }
        Thread.sleep(50);
    } while (System.nanoTime() < deadline);
    throw new AssertionError("broker threads still alive: " + leaked);
}
```

辅助方法 `randomPort()` 用 `ServerSocket(0)`。补 import。

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=BootstrapLifecycleTest test`
Expected: FAIL，`broker threads still alive`。

- [x] **Step 3: OffloadExecutor / AuthExecutor / AclExecutor 可关闭**

`OffloadExecutor`：

```java
/**
 * 停止接收新任务并释放线程池
 */
public void shutdown() {
    if (executor instanceof ThreadPoolExecutor pool) {
        pool.shutdown();
    }
}
```

`AuthExecutor` / `AclExecutor`：

```java
/**
 * 释放鉴权/ACL 线程池
 */
public void shutdown() {
    offloadExecutor.shutdown();
}
```

- [x] **Step 4: TrafficHandlerLoader.release**

接口：

```java
/**
 * 释放流控处理器
 */
default void release() {
}
```

`CacheTrafficHandlerLoader`：

```java
@Override
public void release() {
    if (trafficShapingHandler instanceof GlobalTrafficShapingHandler global) {
        global.release();
    } else if (trafficShapingHandler instanceof GlobalChannelTrafficShapingHandler globalChannel) {
        globalChannel.release();
    }
}
```

补 import 两个 Netty 类型。

- [x] **Step 5: `AbstractReceiveContext.shutdown` 释放全部资源**

```java
@Override
public void shutdown() {
    if (sessionManager != null) {
        sessionManager.shutdown();
    }
    if (clusterRegistry != null) {
        try {
            clusterRegistry.shutdown().subscribe();
        } catch (Exception e) {
            log.warn("cluster shutdown failed", e);
        }
    }
    if (timeAckManager != null) {
        try {
            timeAckManager.stop();
        } catch (Exception e) {
            log.warn("time ack manager stop failed", e);
        }
    }
    if (trafficHandlerLoader != null) {
        try {
            trafficHandlerLoader.release();
        } catch (Exception e) {
            log.warn("traffic handler release failed", e);
        }
    }
    if (authExecutor != null) {
        authExecutor.shutdown();
    }
    if (aclExecutor != null) {
        aclExecutor.shutdown();
    }
    if (loopResources != null) {
        loopResources.dispose();
    }
}
```

- [x] **Step 6: `Bootstrap.shutdown` 释放 Reactor scheduler**

在 `context.shutdown()` 之后：

```java
disposeScheduler(holder.getDispatchScheduler());
disposeScheduler(holder.getClusterScheduler());
disposeScheduler(holder.getPublishScheduler());
disposeScheduler(holder.getControlScheduler());
```

```java
private static void disposeScheduler(Scheduler scheduler) {
    if (scheduler != null) {
        scheduler.dispose();
    }
}
```

补 import `reactor.core.scheduler.Scheduler`。

- [x] **Step 7: `MqttTransport` 移除 shutdown hook**

```java
private final Thread shutdownHook;

public MqttTransport(Receiver receiver, MqttConfiguration configuration) {
    this.receiver = receiver;
    this.configuration = configuration;
    this.shutdownHook = new Thread(() ->
            Optional.ofNullable(disposableServer).ifPresent(DisposableServer::dispose));
    Runtime.getRuntime().addShutdownHook(shutdownHook);
}

@Override
public void dispose() {
    try {
        Runtime.getRuntime().removeShutdownHook(shutdownHook);
    } catch (IllegalStateException ignored) {
        // JVM 正在关闭，hook 已由 JVM 接管
    }
    if (disposableServer != null) {
        this.disposableServer.dispose();
    }
}
```

- [x] **Step 8: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=BootstrapLifecycleTest test`
Expected: PASS。

- [x] **Step 9: 全量单测**

Run: `mvn -pl jmqx-broker test`
Expected: BUILD SUCCESS。

- [x] **Step 10: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/concurrent/OffloadExecutor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/auth/AuthExecutor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/acl/AclExecutor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/traffic/TrafficHandlerLoader.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/traffic/impl/CacheTrafficHandlerLoader.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/AbstractReceiveContext.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/transport/impl/MqttTransport.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/Bootstrap.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/BootstrapLifecycleTest.java
git commit -m "fix(v5): 关闭上下文时释放线程池、调度器与流控资源"
```

---

## Task H6: 迟到 CONNECT 集成回归与吞吐基准（遗留 6、设计 §11）

**Files:**
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SessionLifecycleTest.java`
- Modify: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`（验收勾选与基准记录）

- [x] **Step 1: 扩展 `RawMqttClient`**

拆出并新增：

```java
public void open() {
    resetConnection();
    this.connection = TcpClient.create()
            .resolver(NoopAddressResolverGroup.INSTANCE)
            .remoteAddress(() -> new InetSocketAddress("127.0.0.1", port))
            .connectNow(Duration.ofSeconds(5));
    ensureMqttPipeline();
    Flux<MqttMessage> inbound = connection.inbound().receiveObject()
            .ofType(MqttMessage.class).publish().autoConnect();
    inbound.subscribe(this::onInbound,
            err -> System.err.println("raw client inbound error: " + err));
}

public void sendConnect(MqttVersion version, String clientId, String username, boolean cleanStart,
                        long sessionExpirySeconds, WillSpec will) {
    ... // 现有 connect 的报文构造部分，username 写入 MqttConnectPayload
    writeAndFlush(connectMessage);
}

public MqttConnAckMessage awaitConnAck(Duration timeout) {
    return (MqttConnAckMessage) awaitMessage(msg -> msg instanceof MqttConnAckMessage, timeout);
}

public void ping() {
    writeAndFlush(MqttMessageBuilder.pingMessage());
    if (awaitMessage(msg -> msg.fixedHeader().messageType() == MqttMessageType.PINGRESP,
            Duration.ofSeconds(5)) == null) {
        throw new IllegalStateException("PINGRESP timeout");
    }
}
```

现有 `connect(version, clientId, cleanStart, expiry, will)` 改为 `open() + sendConnect(...) + awaitConnAck`；
新增带 username 的重载。

- [x] **Step 2: 写集成回归**

`Mqtt5SessionLifecycleTest` 增加（需要 import `AuthManager` 与 `CountDownLatch`）：

```java
@Test
void lateAuthFailureDoesNotCloseSuccessorConnection() throws Exception {
    CountDownLatch authStarted = new CountDownLatch(1);
    CountDownLatch releaseAuth = new CountDownLatch(1);
    AuthManager auth = new AuthManager() {
        @Override
        public boolean auth(String clientId, String username, byte[] password) {
            if ("slow".equals(username)) {
                authStarted.countDown();
                try {
                    releaseAuth.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return false;
            }
            return true;
        }
    };
    MqttConfiguration config = config(randomPort());
    Bootstrap bootstrap = new Bootstrap(config, null, auth, noopDispatcher());
    bootstrap.start().block(TIMEOUT);
    String clientId = "late-auth-" + UUID.randomUUID();
    try (RawMqttClient late = new RawMqttClient(config.getPort());
         RawMqttClient successor = new RawMqttClient(config.getPort())) {
        late.open();
        late.sendConnect(MqttVersion.MQTT_5, clientId, "slow", true, 0, null);
        assertTrue(authStarted.await(5, TimeUnit.SECONDS));

        assertAccepted(successor.connect(MqttVersion.MQTT_5, clientId, "fast", true, 0, null));
        successor.ping();

        releaseAuth.countDown();
        MqttConnAckMessage refused = late.awaitConnAck(Duration.ofSeconds(5));
        assertNotNull(refused);
        assertFalse(refused.variableHeader().connectReturnCode()
                == MqttConnectReturnCode.CONNECTION_ACCEPTED);
        // 迟到的失败续作不得关闭后继连接
        successor.ping();
    } finally {
        bootstrap.shutdown();
    }
}
```

- [x] **Step 3: 运行集成回归**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test`
Expected: PASS。

- [x] **Step 4: 基线 worktree**

```bash
git worktree add /tmp/jmqx-phase-a-baseline 0a37c90^
cd /tmp/jmqx-phase-a-baseline
mvn -q -pl jmqx-broker -am -DskipTests -Dsurefire.failIfNoSpecifiedTests=false install
```

- [x] **Step 5: 基线压测（3 次取最好）**

对基线与 HEAD 分别执行：

```bash
mvn -pl jmqx-broker -Djmqx.benchmark.tests=true -Dtest=MqttLoadBenchmarkTest \
    -Dsurefire.failIfNoSpecifiedTests=false \
    -Dbench.subscribers=10 -Dbench.publishers=4 -Dbench.messages=20000 \
    -Dbench.payloadBytes=128 -Dbench.port=18831 test
```

记录 `throughput` 输出。基线目录内重复 3 次，HEAD 目录内重复 3 次。

判定：HEAD 最好成绩 ≥ 基线最好成绩的 90% 视为不回退。

- [x] **Step 6: 清理 worktree**

```bash
cd /Users/maxid/Develop/IdeaProjects/github/jmqx
git worktree remove /tmp/jmqx-phase-a-baseline
```

- [x] **Step 7: 记录结果并勾选验收**

在设计文档 §11 勾选吞吐项，写入基线与 HEAD 的实测值、机器信息与判定结论；在本文档 Task H6 末尾记录同样数据。

- [x] **Step 8: 提交**

```bash
git add jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SessionLifecycleTest.java \
        docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md \
        docs/superpowers/plans/2026-12-03-jmqx-mqtt5-phase-a-hardening.md
git commit -m "test(v5): 补充迟到 CONNECT 集成回归并记录吞吐基准"
```

### 实测结果（2026-12-03）

**基准命令**（HEAD 与基线各执行 3 次，端口依次 18831/18832/18833）：

```bash
mvn -pl jmqx-broker -Djmqx.benchmark.tests=true -Dtest=MqttLoadBenchmarkTest \
    -Dsurefire.failIfNoSpecifiedTests=false \
    -Dbench.subscribers=10 -Dbench.publishers=4 -Dbench.messages=20000 \
    -Dbench.payloadBytes=128 -Dbench.port=<端口> test
```

基线 commit：`0a37c90^`（`3e588ab`，临时 worktree `/tmp/jmqx-phase-a-baseline`，已清理）。
输出中的 `throughput` 为端到端发布完成速率（含 10 路扇出投递）。

| 轮次 | 基线 throughput (msg/s) | HEAD throughput (msg/s) |
| --- | --- | --- |
| 1 | 7495 | 8699 |
| 2 | 7602 | 8432 |
| 3 | 7293 | 8678 |
| **最好值** | **7602** | **8699** |

- 比值：8699 / 7602 = **114.4%**
- 判定：HEAD 最好成绩 ≥ 基线最好成绩的 90%，**PUBLISH 热路径吞吐不回退**（通过）。
- 机器信息：Apple M1 Max，`hw.ncpu=10`，`openjdk version "17.0.17" 2025-10-21 LTS`。
- 说明：两轮均未出现 `<1000 msg/s` 的异常结果，无需因端口占用重跑；本任务的既定对比命令使用 10 订阅者/4 发布者，设计文档中的 ~116k msg/s 为历史不同参数下的基线，本次只做同参数前/后对比。
- 说明：每次 `mvn test` 均为冷 JVM、无预热，best-of-3 仅用于同参数回归门限；本次 114.4% 相对 90% 门限有 14%+ 正向余量。

---

## 完成标准

- [x] `mvn -pl jmqx-broker test` 全部通过。
- [x] `mvn -pl jmqx-broker -Dtest=MqttNetworkProtocolTest,Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test` 全部通过。
- [x] 设计文档 §11 全部勾选；遗留 1–6、8、9、11、12 均有代码或测试闭环。
- [x] 遗留 10 的残余窗口在设计文档中明确记录（CONNACK 已先于 Close 广播入队，仍缺 flush 屏障）。
