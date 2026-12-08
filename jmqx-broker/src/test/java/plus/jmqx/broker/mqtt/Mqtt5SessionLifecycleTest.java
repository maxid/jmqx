package plus.jmqx.broker.mqtt;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.auth.AuthManager;
import plus.jmqx.broker.config.ConnectMode;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectMessage;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage;
import plus.jmqx.broker.mqtt.message.dispatch.DisconnectMessage;
import plus.jmqx.broker.mqtt.message.dispatch.PlatformDispatcher;
import plus.jmqx.broker.mqtt.message.dispatch.PublishMessage;
import plus.jmqx.broker.support.RawMqttClient;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * MQTT 5 会话生命周期网络测试
 *
 * @author maxid
 * @since 2026/12/2
 */
@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(60)
class Mqtt5SessionLifecycleTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private static int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static MqttConfiguration config(int port) {
        MqttConfiguration config = new MqttConfiguration();
        config.setSslEnable(false);
        config.setWiretap(false);
        config.setPort(port);
        config.setSecurePort(-1);
        config.setWebsocketPort(-1);
        config.setWebsocketSecurePort(-1);
        config.setSessionExpirySweepIntervalMillis(100L);
        config.setMaxExpiryTasksPerTick(1000);
        // KICK + 0s 保护期：消除 duplicate-clientId 保护期对生命周期时序的干扰；
        // UNIQUE / 保护期拒绝语义由 DefaultSessionManagerTest 覆盖。
        config.setConnectMode(ConnectMode.KICK);
        config.setNotKickSeconds(0);
        config.getClusterConfig().setNamespace("jmqx-v5-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config, noopDispatcher());
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static void assertAccepted(MqttConnAckMessage ack) {
        assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED,
                ack.variableHeader().connectReturnCode());
    }

    private static void awaitSessionAbsent(MqttConfiguration config, String clientId, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        ReceiveContext<?> ctx = null;
        plus.jmqx.broker.mqtt.channel.MqttSession session = null;
        while (System.nanoTime() < deadline) {
            ctx = NamespaceContextHolder.get(
                    config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                    .getContext();
            if (ctx == null) {
                throw new AssertionError("context missing while awaiting session absent: " + clientId);
            }
            session = ctx.getSessionRegistry().get(clientId);
            if (session == null) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while awaiting session absent: " + clientId, e);
            }
        }
        ctx = NamespaceContextHolder.get(
                config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                .getContext();
        if (ctx == null) {
            throw new AssertionError("context missing while awaiting session absent: " + clientId);
        }
        session = ctx.getSessionRegistry().get(clientId);
        if (session == null) {
            // 会话恰在循环退出与终检之间消失
            return;
        }
        throw new AssertionError("session still present: " + clientId
                + " status=" + session.getStatus()
                + " expireAt=" + session.getExpireAt()
                + " now=" + System.currentTimeMillis());
    }

    private static void awaitOfflineQueue(MqttConfiguration config, String clientId, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            ReceiveContext<?> ctx = NamespaceContextHolder.get(
                    config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                    .getContext();
            if (ctx == null) {
                throw new AssertionError("context missing while awaiting offline queue: " + clientId);
            }
            plus.jmqx.broker.mqtt.channel.MqttSession session = ctx.getSessionRegistry().get(clientId);
            plus.jmqx.broker.mqtt.registry.MessageRegistry registry = ctx.getMessageRegistry();
            if (session != null && session.getStatus() == plus.jmqx.broker.mqtt.channel.SessionStatus.OFFLINE
                    && registry instanceof plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry dmr
                    && dmr.hasSessionMessage(clientId)) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while awaiting offline queue: " + clientId, e);
            }
        }
        throw new AssertionError("offline queue not populated before expiry: " + clientId);
    }

    private static void awaitNoResidue(MqttConfiguration config, String clientId, String topic, MqttQoS qos,
                                       Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            ReceiveContext<?> ctx = NamespaceContextHolder.get(
                    config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                    .getContext();
            if (ctx == null) {
                throw new AssertionError("context missing while awaiting no residue: " + clientId);
            }
            boolean topicClean = ctx.getTopicRegistry().getSubscribesByTopic(topic, qos).isEmpty();
            plus.jmqx.broker.mqtt.registry.MessageRegistry registry = ctx.getMessageRegistry();
            boolean queueClean = !(registry instanceof plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry dmr)
                    || !dmr.hasSessionMessage(clientId);
            if (topicClean && queueClean) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while awaiting no residue: " + clientId, e);
            }
        }
        throw new AssertionError("session residue not cleaned: clientId=" + clientId + ", topic=" + topic);
    }

    private static PlatformDispatcher noopDispatcher() {
        return new PlatformDispatcher() {
            @Override
            public Mono<Void> onConnect(plus.jmqx.broker.mqtt.message.dispatch.ConnectMessage message) {
                return Mono.empty();
            }

            @Override
            public Mono<Void> onDisconnect(plus.jmqx.broker.mqtt.message.dispatch.DisconnectMessage message) {
                return Mono.empty();
            }

            @Override
            public Mono<Void> onConnectionLost(plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage message) {
                return Mono.empty();
            }

            @Override
            public Mono<Void> onPublish(plus.jmqx.broker.mqtt.message.dispatch.PublishMessage message) {
                return Mono.empty();
            }
        };
    }

    private static void assertPayload(MqttPublishMessage message, String expected) {
        try {
            ByteBuf payload = message.payload();
            byte[] bytes = new byte[payload.readableBytes()];
            payload.readBytes(bytes);
            payload.resetReaderIndex();
            assertEquals(expected, new String(bytes, StandardCharsets.UTF_8));
        } finally {
            ReferenceCountUtil.release(message);
        }
    }

    private static void assertWillProperties(MqttPublishMessage message) {
        MqttProperties properties = message.variableHeader().properties();
        MqttProperties.MqttProperty<?> contentType =
                properties.getProperty(MqttProperties.MqttPropertyType.CONTENT_TYPE.value());
        assertTrue(contentType instanceof MqttProperties.StringProperty);
        assertEquals("text/plain", ((MqttProperties.StringProperty) contentType).value());

        boolean userPropertyFound = false;
        for (MqttProperties.MqttProperty<?> property : properties.getProperties(
                MqttProperties.MqttPropertyType.USER_PROPERTY.value())) {
            if (property instanceof MqttProperties.UserProperty userProperty
                    && "tenant".equals(userProperty.value().key)
                    && "t1".equals(userProperty.value().value)) {
                userPropertyFound = true;
            }
        }
        assertTrue(userPropertyFound, "will user property tenant=t1 missing");
    }

    /**
     * 同一连接上的迟到 CONNECT 在 successor 接管会话后失败，不得把拒绝续作作用到 successor。
     * <p>旧实现从共享会话读取当前连接，会把拒绝 CONNACK 写到新连接并将其关闭。</p>
     */
    @Test
    void lateAuthFailureDoesNotCloseSuccessorConnection() throws Exception {
        CountDownLatch authStarted = new CountDownLatch(1);
        CountDownLatch releaseAuth = new CountDownLatch(1);
        CountDownLatch authFailed = new CountDownLatch(1);
        AtomicBoolean released = new AtomicBoolean(true);
        AuthManager auth = new AuthManager() {
            @Override
            public boolean auth(String clientId, String username, byte[] password) {
                if ("slow".equals(username)) {
                    authStarted.countDown();
                    try {
                        released.set(releaseAuth.await(30, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        released.set(false);
                        Thread.currentThread().interrupt();
                    }
                    return false;
                }
                return true;
            }
        };
        PlatformDispatcher dispatcher = new PlatformDispatcher() {
            @Override
            public Mono<Void> onConnect(ConnectMessage message) {
                return Mono.empty();
            }

            @Override
            public Mono<Void> onDisconnect(DisconnectMessage message) {
                return Mono.empty();
            }

            @Override
            public Mono<Void> onConnectionLost(ConnectionLostMessage message) {
                if (message.getStatus() == SessionStatus.AUTH_FAILED) {
                    authFailed.countDown();
                }
                return Mono.empty();
            }

            @Override
            public Mono<Void> onPublish(PublishMessage message) {
                return Mono.empty();
            }
        };
        MqttConfiguration config = config(randomPort());
        // 失败时机必须由 releaseAuth 决定，不能被默认鉴权超时提前触发
        config.setAuthTimeoutMillis(30_000L);
        Bootstrap bootstrap = new Bootstrap(config, null, auth, dispatcher);
        bootstrap.start().block(TIMEOUT);
        String clientId = "late-auth-" + UUID.randomUUID();
        try (RawMqttClient predecessor = new RawMqttClient(config.getPort());
             RawMqttClient successor = new RawMqttClient(config.getPort())) {
            // cleanStart=false：建立在线持久会话 S
            assertAccepted(predecessor.connect(MqttVersion.MQTT_5, clientId, "fast", false, 30, null));

            // 同一 TCP 上的第二个 CONNECT 进入慢鉴权，其续作来源仍是 predecessor
            predecessor.sendConnect(MqttVersion.MQTT_5, clientId, "slow", false, 30, null);
            assertTrue(authStarted.await(5, TimeUnit.SECONDS));

            // successor 接管 S：predecessor 被关闭，S 的当前绑定变为 successor
            assertAccepted(successor.connect(MqttVersion.MQTT_5, clientId, "fast", false, 30, null));
            successor.ping();

            releaseAuth.countDown();
            assertTrue(authFailed.await(5, TimeUnit.SECONDS));
            assertTrue(released.get(), "auth released before timeout");

            // 旧实现会通过 successor 写拒绝 CONNACK 并关闭它，ping 随即失败
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (System.nanoTime() < deadline) {
                successor.ping();
                Thread.sleep(20);
            }
        } finally {
            releaseAuth.countDown();
            bootstrap.shutdown();
        }
    }

    @Test
    void cleanStartFalseResumesSubscription() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = first.connect(MqttVersion.MQTT_5, "resume-1", false, 30, null);
            assertAccepted(ack);
            assertFalse(ack.variableHeader().isSessionPresent());
            first.subscribe("session/resume", MqttQoS.AT_MOST_ONCE);
            first.disconnect((byte) 0x00);
        }
        try (RawMqttClient second = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = second.connect(MqttVersion.MQTT_5, "resume-1", false, 30, null);
            assertAccepted(ack);
            assertTrue(ack.variableHeader().isSessionPresent());
            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "resume-pub", true, 0, null));
            publisher.publish("session/resume", "hello", MqttQoS.AT_MOST_ONCE);
            MqttPublishMessage message = second.awaitPublish(TIMEOUT);
            assertNotNull(message);
            assertPayload(message, "hello");
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void cleanStartTrueDropsSubscription() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            assertAccepted(first.connect(MqttVersion.MQTT_5, "clean-1", false, 30, null));
            first.subscribe("session/clean", MqttQoS.AT_MOST_ONCE);
            first.disconnect((byte) 0x00);
        }
        try (RawMqttClient second = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = second.connect(MqttVersion.MQTT_5, "clean-1", true, 30, null);
            assertAccepted(ack);
            assertFalse(ack.variableHeader().isSessionPresent());
            second.subscribe("session/control", MqttQoS.AT_MOST_ONCE);
            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "clean-pub", true, 0, null));
            publisher.publish("session/clean", "gone", MqttQoS.AT_MOST_ONCE);
            publisher.publish("session/control", "alive", MqttQoS.AT_MOST_ONCE);
            MqttPublishMessage control = second.awaitPublish("session/control", TIMEOUT);
            assertNotNull(control, "positive control message not delivered");
            assertPayload(control, "alive");
            assertNull(second.awaitPublish("session/clean", Duration.ofMillis(500)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void sessionExpiryDropsOfflineQueue() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "expire-1", false, 5, null));
            subscriber.subscribe("session/expire", MqttQoS.AT_LEAST_ONCE);
            subscriber.disconnect((byte) 0x00);

            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "expire-pub", true, 0, null));
            publisher.publishAndAwaitAck("session/expire", "queued", MqttQoS.AT_LEAST_ONCE);
            awaitOfflineQueue(config, "expire-1", Duration.ofSeconds(2));
            awaitSessionAbsent(config, "expire-1", Duration.ofSeconds(8));

            RawMqttClient reconnect = new RawMqttClient(config.getPort());
            MqttConnAckMessage ack = reconnect.connect(MqttVersion.MQTT_5, "expire-1", false, 30, null);
            assertAccepted(ack);
            assertFalse(ack.variableHeader().isSessionPresent());
            assertNull(reconnect.awaitPublish(Duration.ofMillis(500)));
            reconnect.close();
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void willDelayCancelledByReconnect() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        RawMqttClient publisher = new RawMqttClient(config.getPort());
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "will-sub-1", true, 0, null));
            subscriber.subscribe("will/topic", MqttQoS.AT_MOST_ONCE);

            assertAccepted(willClient.connect(MqttVersion.MQTT_5, "will-client-1", false, 30,
                    new RawMqttClient.WillSpec("will/topic", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 1, null, null, null)));
            willClient.closeAbrupt();

            Thread.sleep(300);
            RawMqttClient reconnected = new RawMqttClient(config.getPort());
            assertAccepted(reconnected.connect(MqttVersion.MQTT_5, "will-client-1", false, 30, null));
            Thread.sleep(1500);
            assertNull(subscriber.awaitPublish(Duration.ofMillis(300)));

            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "will-alive-pub", true, 0, null));
            publisher.publish("will/topic", "alive", MqttQoS.AT_MOST_ONCE);
            MqttPublishMessage alive = subscriber.awaitPublish("will/topic", TIMEOUT);
            assertNotNull(alive, "positive control message not delivered");
            assertPayload(alive, "alive");
            reconnected.close();
        } finally {
            subscriber.close();
            willClient.close();
            publisher.close();
            broker.shutdown();
        }
    }

    @Test
    void willDelayPublishesAfterDelay() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "will-sub-2", true, 0, null));
            subscriber.subscribe("will/delay", MqttQoS.AT_MOST_ONCE);

            assertAccepted(willClient.connect(MqttVersion.MQTT_5, "will-client-2", false, 30,
                    new RawMqttClient.WillSpec("will/delay", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 1, "text/plain", "tenant", "t1")));
            long start = System.nanoTime();
            willClient.closeAbrupt();

            assertNull(subscriber.awaitPublish(Duration.ofMillis(300)));
            MqttPublishMessage message = subscriber.awaitPublish(Duration.ofSeconds(3));
            assertNotNull(message);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsedMillis >= 900, "will published too early: " + elapsedMillis + "ms");
            assertTrue(elapsedMillis < 3000, "will published too late: " + elapsedMillis + "ms");
            assertWillProperties(message);
            assertPayload(message, "gone");
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

    @Test
    void normalDisconnectDoesNotPublishWill() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        RawMqttClient publisher = new RawMqttClient(config.getPort());
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "will-sub-3", true, 0, null));
            subscriber.subscribe("will/normal", MqttQoS.AT_MOST_ONCE);
            subscriber.subscribe("will/control", MqttQoS.AT_MOST_ONCE);

            assertAccepted(willClient.connect(MqttVersion.MQTT_5, "will-client-3", false, 30,
                    new RawMqttClient.WillSpec("will/normal", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 0, null, null, null)));
            willClient.disconnect((byte) 0x00);
            assertNull(subscriber.awaitPublish(Duration.ofMillis(500)));

            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "will-normal-pub", true, 0, null));
            publisher.publish("will/control", "alive", MqttQoS.AT_MOST_ONCE);
            MqttPublishMessage control = subscriber.awaitPublish("will/control", TIMEOUT);
            assertNotNull(control, "positive control message not delivered");
            assertPayload(control, "alive");
        } finally {
            subscriber.close();
            willClient.close();
            publisher.close();
            broker.shutdown();
        }
    }

    @Test
    void disconnectThenImmediateCloseSuppressesWill() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap bootstrap = start(config);
        String clientId = "will-disconnect-" + UUID.randomUUID();
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "sub-" + clientId, true, 0, null));
            subscriber.subscribe("will/close", MqttQoS.AT_MOST_ONCE);
            subscriber.subscribe("will/control", MqttQoS.AT_MOST_ONCE);

            assertAccepted(publisher.connect(MqttVersion.MQTT_5, clientId, true, 30,
                    new RawMqttClient.WillSpec("will/close", "bye", MqttQoS.AT_MOST_ONCE,
                            false, 0, null, null, null)));
            publisher.disconnect((byte) 0x00);

            MqttPublishMessage unexpected = subscriber.awaitPublish("will/close", Duration.ofSeconds(2));
            if (unexpected != null) {
                ReferenceCountUtil.release(unexpected.payload());
                fail("will published on clean disconnect");
            }

            try (RawMqttClient controlPublisher = new RawMqttClient(config.getPort())) {
                assertAccepted(controlPublisher.connect(MqttVersion.MQTT_5, "control-" + clientId, true, 0, null));
                controlPublisher.publish("will/control", "alive", MqttQoS.AT_MOST_ONCE);
                MqttPublishMessage control = subscriber.awaitPublish("will/control", TIMEOUT);
                assertNotNull(control, "positive control message not delivered");
                assertPayload(control, "alive");
            }
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void disconnectWithWillReasonPublishesWill() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "will-sub-4", true, 0, null));
            subscriber.subscribe("will/reason", MqttQoS.AT_MOST_ONCE);

            assertAccepted(willClient.connect(MqttVersion.MQTT_5, "will-client-4", false, 30,
                    new RawMqttClient.WillSpec("will/reason", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 0, null, null, null)));
            willClient.disconnect((byte) 0x04);
            MqttPublishMessage message = subscriber.awaitPublish(Duration.ofSeconds(3));
            assertNotNull(message);
            assertPayload(message, "gone");
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

    @Test
    void assignedClientIdentifierIsReturnedAndResumable() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = first.connect(MqttVersion.MQTT_5, "", true, 30, null);
            assertAccepted(ack);
            MqttProperties properties = ack.variableHeader().properties();
            MqttProperties.MqttProperty<?> property = properties.getProperty(
                    MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value());
            assertTrue(property instanceof MqttProperties.StringProperty);
            String assigned = ((MqttProperties.StringProperty) property).value();
            assertFalse(assigned.isEmpty());
            first.subscribe("assigned/topic", MqttQoS.AT_MOST_ONCE);
            first.disconnect((byte) 0x00);

            RawMqttClient second = new RawMqttClient(config.getPort());
            MqttConnAckMessage secondAck = second.connect(MqttVersion.MQTT_5, assigned, false, 30, null);
            assertAccepted(secondAck);
            assertTrue(secondAck.variableHeader().isSessionPresent());
            second.close();
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void v311SessionPresentTracksCleanSession() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = first.connect(MqttVersion.MQTT_3_1_1, "v3-resume", false, 0, null);
            assertAccepted(ack);
            assertFalse(ack.variableHeader().isSessionPresent());
            first.subscribe("v3/topic", MqttQoS.AT_MOST_ONCE);
            first.disconnect((byte) 0x00);
        }
        try (RawMqttClient second = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = second.connect(MqttVersion.MQTT_3_1_1, "v3-resume", false, 0, null);
            assertAccepted(ack);
            assertTrue(ack.variableHeader().isSessionPresent());
            second.disconnect((byte) 0x00);
        }
        try (RawMqttClient clean = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = clean.connect(MqttVersion.MQTT_3_1_1, "v3-resume", true, 0, null);
            assertAccepted(ack);
            assertFalse(ack.variableHeader().isSessionPresent());
        } finally {
            broker.shutdown();
        }
    }

    /**
     * 空 clientId 在各协议下的解析规则。
     * <p>v3.1 空 clientId 由 Netty codec 在编码/解码层拒绝（{@code MqttIdentifierRejectedException} /
     * invalid message），不会产生 CONNACK，因此此处不做网络层断言；其解析规则由
     * {@link plus.jmqx.broker.mqtt.session.ClientIdResolverTest} 覆盖。</p>
     */
    @Test
    void emptyClientIdRulesPerProtocol() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try {
            try (RawMqttClient v5 = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = v5.connect(MqttVersion.MQTT_5, "", false, 0, null);
                assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                        ack.variableHeader().connectReturnCode());
            }
            try (RawMqttClient v311 = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = v311.connect(MqttVersion.MQTT_3_1_1, "", false, 0, null);
                assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                        ack.variableHeader().connectReturnCode());
            }
            // v3.1.1 空 clientId + cleanSession=1：允许连接（服务端内部生成 ID）
            try (RawMqttClient v311Clean = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = v311Clean.connect(MqttVersion.MQTT_3_1_1, "", true, 0, null);
                assertAccepted(ack);
                v311Clean.disconnect((byte) 0x00);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void willDelayClampedBySessionExpiry() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "will-sub-5", true, 0, null));
            subscriber.subscribe("will/clamp", MqttQoS.AT_MOST_ONCE);

            assertAccepted(willClient.connect(MqttVersion.MQTT_5, "will-client-5", false, 1,
                    new RawMqttClient.WillSpec("will/clamp", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 10, null, null, null)));
            long start = System.nanoTime();
            willClient.closeAbrupt();

            assertNull(subscriber.awaitPublish(Duration.ofMillis(300)));
            // session expiry=1s，Will delay=10s：应在会话过期时（约 1s）发布，而不是 10s
            MqttPublishMessage message = subscriber.awaitPublish(Duration.ofSeconds(3));
            assertNotNull(message);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsedMillis >= 900, "will published too early: " + elapsedMillis + "ms");
            assertTrue(elapsedMillis < 3000, "will published too late: " + elapsedMillis + "ms");
            assertPayload(message, "gone");
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

    @Test
    void expiredSessionLeavesNoRegistryResidue() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "residue-1", false, 5, null));
            subscriber.subscribe("residue/topic", MqttQoS.AT_LEAST_ONCE);
            subscriber.disconnect((byte) 0x00);

            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "residue-pub", true, 0, null));
            publisher.publishAndAwaitAck("residue/topic", "queued", MqttQoS.AT_LEAST_ONCE);
            awaitOfflineQueue(config, "residue-1", Duration.ofSeconds(2));
            awaitSessionAbsent(config, "residue-1", Duration.ofSeconds(8));
            awaitNoResidue(config, "residue-1", "residue/topic", MqttQoS.AT_LEAST_ONCE, Duration.ofSeconds(2));

            ReceiveContext<?> context = NamespaceContextHolder.get(
                    config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                    .getContext();
            assertNotNull(context);
            assertNull(context.getSessionRegistry().get("residue-1"));
            assertTrue(context.getTopicRegistry()
                    .getSubscribesByTopic("residue/topic", MqttQoS.AT_LEAST_ONCE).isEmpty());
            assertTrue(context.getMessageRegistry().getSessionMessage("residue-1").isEmpty());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void expiredBeforeSweepReconnectStartsNewSession() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        config.setSessionExpirySweepIntervalMillis(60_000L);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            assertAccepted(first.connect(MqttVersion.MQTT_5, "expire-before-sweep", false, 1, null));
            first.disconnect((byte) 0x00);
        }
        Thread.sleep(1300);
        try (RawMqttClient second = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = second.connect(MqttVersion.MQTT_5, "expire-before-sweep", false, 30, null);
            assertAccepted(ack);
            assertFalse(ack.variableHeader().isSessionPresent());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void qos1UnacknowledgedPublishIsResentWithOriginalPacketIdAndDup() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient publisher = new RawMqttClient(config.getPort());
        String clientId = "resume-qos1-unacked";
        int packetId;
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, clientId, false, 30, null));
            subscriber.subscribe("resume/qos1", MqttQoS.AT_LEAST_ONCE);
            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "resume-qos1-pub", true, 0, null));
            publisher.publishAndAwaitAck("resume/qos1", "unacked", MqttQoS.AT_LEAST_ONCE);
            MqttPublishMessage first = subscriber.awaitPublish("resume/qos1", TIMEOUT);
            assertNotNull(first);
            packetId = first.variableHeader().packetId();
            ReferenceCountUtil.release(first);
            subscriber.closeAbrupt();
        } finally {
            subscriber.close();
            publisher.close();
        }
        try (RawMqttClient resumed = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, clientId, false, 30, null);
            assertAccepted(ack);
            assertTrue(ack.variableHeader().isSessionPresent());
            MqttPublishMessage retransmitted = resumed.awaitPublish("resume/qos1", TIMEOUT);
            assertNotNull(retransmitted);
            assertEquals(packetId, retransmitted.variableHeader().packetId());
            assertTrue(retransmitted.fixedHeader().isDup());
            resumed.write(MqttMessageBuilder.publishAckMessage(packetId));
            ReferenceCountUtil.release(retransmitted);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void unackedMessagesResumeInOrderAcrossTakeoverWithReceiveMaximumOne() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        RawMqttClient firstConnection = new RawMqttClient(config.getPort());
        RawMqttClient publisher = new RawMqttClient(config.getPort());
        String clientId = "resume-qos1-takeover";
        MqttProperties receiveMaximum = new MqttProperties();
        receiveMaximum.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM.value(), 1));
        int firstPacketId;
        int secondPacketId;
        try {
            assertAccepted(firstConnection.connect(MqttVersion.MQTT_5, clientId, false, 30, null, receiveMaximum));
            firstConnection.subscribe("resume/takeover", MqttQoS.AT_LEAST_ONCE);
            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "resume-takeover-pub", true, 0, null));
            publisher.publishAndAwaitAck("resume/takeover", "first", MqttQoS.AT_LEAST_ONCE);
            publisher.publishAndAwaitAck("resume/takeover", "second", MqttQoS.AT_LEAST_ONCE);
            MqttPublishMessage first = firstConnection.awaitPublishPayload("first", TIMEOUT);
            assertNotNull(first);
            firstPacketId = first.variableHeader().packetId();
            ReferenceCountUtil.release(first);
            assertNull(firstConnection.awaitPublish(Duration.ofMillis(300)));

            try (RawMqttClient resumed = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, clientId, false, 30, null, receiveMaximum);
                assertAccepted(ack);
                assertTrue(ack.variableHeader().isSessionPresent());
                MqttPublishMessage retransmitted = resumed.awaitPublishPayload("first", TIMEOUT);
                assertNotNull(retransmitted);
                assertEquals(firstPacketId, retransmitted.variableHeader().packetId());
                assertTrue(retransmitted.fixedHeader().isDup());
                resumed.write(MqttMessageBuilder.publishAckMessage(firstPacketId));
                ReferenceCountUtil.release(retransmitted);

                MqttPublishMessage second = resumed.awaitPublishPayload("second", TIMEOUT);
                assertNotNull(second);
                secondPacketId = second.variableHeader().packetId();
                assertTrue(secondPacketId > 0);
                resumed.write(MqttMessageBuilder.publishAckMessage(secondPacketId));
                ReferenceCountUtil.release(second);
            }
        } finally {
            firstConnection.close();
            publisher.close();
            broker.shutdown();
        }
    }

    @Test
    void qos2WaitingPubCompResendsPubRelWithOriginalPacketId() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient publisher = new RawMqttClient(config.getPort());
        String clientId = "resume-qos2-pubrel";
        int packetId;
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, clientId, false, 30, null));
            subscriber.subscribe("resume/qos2", MqttQoS.EXACTLY_ONCE);
            assertAccepted(publisher.connect(MqttVersion.MQTT_5, "resume-qos2-pub", true, 0, null));
            int publisherPacketId = publisher.publish("resume/qos2", "unacked-q2", MqttQoS.EXACTLY_ONCE);
            MqttMessage pubRec = publisher.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.PUBREC, TIMEOUT);
            assertNotNull(pubRec);
            publisher.write(MqttMessageBuilder.publishRelMessage(publisherPacketId));
            MqttMessage pubComp = publisher.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.PUBCOMP, TIMEOUT);
            assertNotNull(pubComp);

            MqttPublishMessage first = subscriber.awaitPublish("resume/qos2", TIMEOUT);
            assertNotNull(first);
            packetId = first.variableHeader().packetId();
            subscriber.write(MqttMessageBuilder.publishRecMessage(packetId));
            ReferenceCountUtil.release(first);
            MqttMessage pubRel = subscriber.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.PUBREL, TIMEOUT);
            assertNotNull(pubRel);
            subscriber.closeAbrupt();
        } finally {
            subscriber.close();
            publisher.close();
        }
        try (RawMqttClient resumed = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, clientId, false, 30, null);
            assertAccepted(ack);
            assertTrue(ack.variableHeader().isSessionPresent());
            MqttMessage pubRel = resumed.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.PUBREL, TIMEOUT);
            assertNotNull(pubRel);
            assertEquals(packetId, ((MqttMessageIdVariableHeader) pubRel.variableHeader()).messageId());
            resumed.write(MqttMessageBuilder.publishCompMessage(packetId));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void invalidDisconnectExpiryReturnsProtocolErrorAndPublishesWill() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient client = new RawMqttClient(config.getPort());
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "invalid-expiry-sub", true, 0, null));
            subscriber.subscribe("will/invalid-expiry", MqttQoS.AT_MOST_ONCE);
            assertAccepted(client.connect(MqttVersion.MQTT_5, "invalid-expiry-client", true, 0,
                    new RawMqttClient.WillSpec("will/invalid-expiry", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 0, null, null, null)));
            MqttProperties properties = new MqttProperties();
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), 1));

            client.write(MqttMessageBuilders.disconnect()
                    .reasonCode((byte) 0x00).properties(properties).build());

            MqttMessage disconnect = client.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.DISCONNECT, TIMEOUT);
            assertNotNull(disconnect);
            assertEquals(0x82, ((MqttReasonCodeAndPropertiesVariableHeader) disconnect.variableHeader())
                    .reasonCode() & 0xFF);
            MqttPublishMessage will = subscriber.awaitPublish("will/invalid-expiry", TIMEOUT);
            assertNotNull(will);
            assertPayload(will, "gone");
        } finally {
            subscriber.close();
            client.close();
            broker.shutdown();
        }
    }

    @Test
    void willDeadlineElapsedBeforeReconnectStillPublishes() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        config.setSessionExpirySweepIntervalMillis(60_000L);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            assertAccepted(subscriber.connect(MqttVersion.MQTT_5, "will-deadline-sub", true, 0, null));
            subscriber.subscribe("will/deadline", MqttQoS.AT_MOST_ONCE);

            assertAccepted(willClient.connect(MqttVersion.MQTT_5, "will-deadline-client", false, 30,
                    new RawMqttClient.WillSpec("will/deadline", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 1, null, null, null)));
            willClient.closeAbrupt();
            Thread.sleep(1300);

            RawMqttClient reconnected = new RawMqttClient(config.getPort());
            try {
                assertAccepted(reconnected.connect(MqttVersion.MQTT_5, "will-deadline-client", false, 30, null));
                MqttPublishMessage message = subscriber.awaitPublish("will/deadline", TIMEOUT);
                assertNotNull(message);
                assertPayload(message, "gone");
            } finally {
                reconnected.close();
            }
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

}
