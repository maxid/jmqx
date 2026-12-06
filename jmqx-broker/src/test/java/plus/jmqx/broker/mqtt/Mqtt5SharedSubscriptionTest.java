package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.support.RawMqttClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MQTT 5 共享订阅网络闭环测试。
 *
 * @author maxid
 * @since 2026/12/6
 */
@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(120)
class Mqtt5SharedSubscriptionTest {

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
        config.getClusterConfig().setNamespace("jmqx-shared-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static MqttSubscriptionOption option(MqttQoS qos) {
        return new MqttSubscriptionOption(qos, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE);
    }

    private static MqttProperties sid(int value) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER.value(), value));
        return properties;
    }

    @Test
    void connackAdvertisesSharedSubscriptionAvailable() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "shared-connack", true, 0, null);
            MqttProperties properties = ack.variableHeader().properties();
            MqttProperties.MqttProperty<?> shared = properties.getProperty(
                    SHARED_SUBSCRIPTION_AVAILABLE.value());
            assertNotNull(shared, "shared subscription available property missing");
            assertEquals(1, ((MqttProperties.IntegerProperty) shared).value());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void roundRobinsWithinGroup() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort());
             RawMqttClient second = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "shared-a", true, 0, null);
            second.connect(MqttVersion.MQTT_5, "shared-b", true, 0, null);
            first.subscribeAndAwait("$share/g/round/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            second.subscribeAndAwait("$share/g/round/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "shared-pub", true, 0, null);

            for (int i = 0; i < 4; i++) {
                publisher.publish("round/topic", "m" + i, MqttQoS.AT_MOST_ONCE);
            }

            Set<String> firstPayloads = awaitPayloads(first, 2);
            Set<String> secondPayloads = awaitPayloads(second, 2);

            assertEquals(Set.of("m0", "m1", "m2", "m3"),
                    union(firstPayloads, secondPayloads));
            assertTrue(disjoint(firstPayloads, secondPayloads));
            assertNoPublish(first);
            assertNoPublish(second);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void normalAndSharedSubscribersBothReceive() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient normal = new RawMqttClient(config.getPort());
             RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            normal.connect(MqttVersion.MQTT_5, "normal-sub", true, 0, null);
            shared.connect(MqttVersion.MQTT_5, "shared-sub", true, 0, null);
            normal.subscribeAndAwait("both/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            shared.subscribeAndAwait("$share/g/both/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "both-pub", true, 0, null);
            publisher.publish("both/topic", "both", MqttQoS.AT_MOST_ONCE);

            assertEquals(Set.of("both"), awaitPayloads(normal, 1));
            assertEquals(Set.of("both"), awaitPayloads(shared, 1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void offlineSharedMemberIsSkippedAndNotQueued() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        String offlineClientId = "shared-offline";
        try {
            try (RawMqttClient first = new RawMqttClient(config.getPort());
                 RawMqttClient second = new RawMqttClient(config.getPort())) {
                first.connect(MqttVersion.MQTT_5, "shared-online", true, 0, null);
                second.connect(MqttVersion.MQTT_5, offlineClientId, true, 30, null);
                first.subscribeAndAwait("$share/g/off/topic", option(MqttQoS.AT_MOST_ONCE),
                        MqttProperties.NO_PROPERTIES);
                second.subscribeAndAwait("$share/g/off/topic", option(MqttQoS.AT_MOST_ONCE),
                        MqttProperties.NO_PROPERTIES);
            }
            awaitStatus(config, offlineClientId, SessionStatus.OFFLINE);

            try (RawMqttClient online = new RawMqttClient(config.getPort());
                 RawMqttClient resumed = new RawMqttClient(config.getPort());
                 RawMqttClient publisher = new RawMqttClient(config.getPort())) {
                online.connect(MqttVersion.MQTT_5, "shared-online-2", true, 30, null);
                online.subscribeAndAwait("$share/g/off/topic", option(MqttQoS.AT_MOST_ONCE),
                        MqttProperties.NO_PROPERTIES);
                publisher.connect(MqttVersion.MQTT_5, "off-pub", true, 0, null);
                for (int i = 0; i < 3; i++) {
                    publisher.publish("off/topic", "o" + i, MqttQoS.AT_MOST_ONCE);
                }
                assertEquals(3, awaitPayloads(online, 3).size());

                MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, offlineClientId,
                        false, 30, null);
                assertTrue(ack.variableHeader().isSessionPresent());
                ReceiveContext<?> context = NamespaceContextHolder.get(
                        config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                        .getContext();
                MqttSession resumedSession = context.getSessionRegistry().get(offlineClientId);
                assertNotNull(resumedSession);
                assertNotNull(resumedSession.getSubscription("$share/g/off/topic"),
                        "shared subscription should be restored after resume");
                assertNoPublish(resumed);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void sharedSubscribeDoesNotDeliverRetained() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient normal = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "ret-pub", true, 0, null);
            int retainedMessageId = publisher.publish("shared/retained",
                    "retained".getBytes(StandardCharsets.UTF_8), MqttQoS.AT_LEAST_ONCE,
                    MqttProperties.NO_PROPERTIES, true);
            publisher.awaitPubAck(retainedMessageId);

            shared.connect(MqttVersion.MQTT_5, "ret-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/shared/retained", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            assertNoPublish(shared);

            normal.connect(MqttVersion.MQTT_5, "ret-normal", true, 0, null);
            normal.subscribeAndAwait("shared/retained", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            assertEquals(Set.of("retained"), awaitPayloads(normal, 1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void subscriptionIdentifierIsDelivered() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_5, "sid-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/sid/topic", option(MqttQoS.AT_LEAST_ONCE), sid(77));
            publisher.connect(MqttVersion.MQTT_5, "sid-pub", true, 0, null);
            publisher.publishAndAwaitAck("sid/topic", "sid", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage message = shared.awaitPublishPayload("sid", TIMEOUT);
            assertNotNull(message);
            try {
                var identifiers = message.variableHeader()
                        .properties().getProperties(SUBSCRIPTION_IDENTIFIER.value());
                assertEquals(1, identifiers.size());
                assertEquals(77, ((MqttProperties.IntegerProperty) identifiers.get(0)).value());
            } finally {
                ReferenceCountUtil.release(message);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void invalidSharedFilterReturnsTopicFilterInvalid() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "invalid-shared", true, 0, null);
            MqttSubAckMessage ack = client.subscribeAndAwaitRaw("$share/g/",
                    option(MqttQoS.AT_MOST_ONCE), MqttProperties.NO_PROPERTIES);
            // Netty 的 grantedQoSLevels() 会把 >2 的原因码折叠为 0x80，需读取原始原因码
            assertEquals(0x8F, ack.payload().reasonCodes().get(0) & 0xFF);
            // 连接仍可用
            client.ping();
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void noLocalSharedSubscriptionDisconnectsWithProtocolError() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "no-local-shared", true, 0, null);
            client.sendSubscribe("$share/g/nl/topic",
                    new MqttSubscriptionOption(MqttQoS.AT_LEAST_ONCE, true, false,
                            MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE),
                    MqttProperties.NO_PROPERTIES);

            MqttMessage disconnect = client.awaitMessage(
                    msg -> msg.fixedHeader().messageType() == MqttMessageType.DISCONNECT,
                    TIMEOUT);
            assertNotNull(disconnect, "expected DISCONNECT");
            assertEquals(0x82, ((MqttReasonCodeAndPropertiesVariableHeader)
                    disconnect.variableHeader()).reasonCode() & 0xFF);
            // DISCONNECT 后服务端应关闭连接：PINGREQ 无法再取得 PINGRESP
            assertThrows(IllegalStateException.class, client::ping);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void qos2SharedDeliveryCompletesHandshake() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_5, "q2-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/q2/topic", option(MqttQoS.EXACTLY_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "q2-pub", true, 0, null);
            publisher.publishQos2AndAwaitComplete("q2/topic", "q2");

            MqttPublishMessage message = shared.awaitPublishPayload("q2", TIMEOUT);
            assertNotNull(message);
            int packetId;
            try {
                packetId = message.variableHeader().packetId();
                assertEquals(MqttQoS.EXACTLY_ONCE, message.fixedHeader().qosLevel());
            } finally {
                ReferenceCountUtil.release(message);
            }

            shared.write(new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(packetId)));
            MqttMessage pubRel = shared.awaitMessage(
                    msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBREL
                            && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == packetId,
                    TIMEOUT);
            assertNotNull(pubRel, "expected PUBREL");
            shared.write(new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.PUBCOMP, false, MqttQoS.AT_MOST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(packetId)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void duplicatePubRelDoesNotRedeliverToShared() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_5, "q2dup-shared", true, 0, null);
            // QoS0 subscription keeps the duplicate-flow assertion simple
            shared.subscribeAndAwait("$share/g/q2dup/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "q2dup-pub", true, 0, null);

            int packetId = publisher.publish("q2dup/topic", "dup", MqttQoS.EXACTLY_ONCE);
            MqttMessage pubRec = publisher.awaitMessage(
                    msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBREC
                            && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == packetId,
                    TIMEOUT);
            assertNotNull(pubRec, "expected PUBREC");
            publisher.write(new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(packetId)));
            MqttMessage pubComp = publisher.awaitMessage(
                    msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBCOMP
                            && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == packetId,
                    TIMEOUT);
            assertNotNull(pubComp, "expected PUBCOMP");

            MqttPublishMessage message = shared.awaitPublishPayload("dup", TIMEOUT);
            assertNotNull(message, "shared member should receive the QoS2 publish after PUBREL");
            ReferenceCountUtil.release(message);

            // Duplicate PUBREL: no cache entry, must not redeliver to the shared group
            publisher.write(new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(packetId)));
            MqttMessage duplicatePubComp = publisher.awaitMessage(
                    msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBCOMP
                            && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == packetId,
                    TIMEOUT);
            assertNotNull(duplicatePubComp, "expected PUBCOMP for duplicate PUBREL");
            assertEquals(0x92, ((MqttPubReplyMessageVariableHeader)
                    duplicatePubComp.variableHeader()).reasonCode() & 0xFF);
            assertNoPublish(shared);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void unsubscribeStopsSharedDelivery() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_5, "unsub-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/unsub/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "unsub-pub", true, 0, null);
            publisher.publish("unsub/topic", "before", MqttQoS.AT_MOST_ONCE);
            assertEquals(Set.of("before"), awaitPayloads(shared, 1));

            shared.unsubscribeAndAwait(99, "$share/g/unsub/topic");
            publisher.publish("unsub/topic", "after", MqttQoS.AT_MOST_ONCE);
            assertNoPublish(shared);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void twoGroupsEachReceiveOneCopy() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort());
             RawMqttClient second = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "group1", true, 0, null);
            second.connect(MqttVersion.MQTT_5, "group2", true, 0, null);
            first.subscribeAndAwait("$share/g1/two/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            second.subscribeAndAwait("$share/g2/two/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "two-pub", true, 0, null);
            publisher.publish("two/topic", "two", MqttQoS.AT_MOST_ONCE);

            assertEquals(Set.of("two"), awaitPayloads(first, 1));
            assertEquals(Set.of("two"), awaitPayloads(second, 1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void v3ClientCanUseSharedSubscription() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_3_1_1, "v3-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/v3/topic", MqttQoS.AT_MOST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "v3-pub", true, 0, null);
            publisher.publish("v3/topic", "v3", MqttQoS.AT_MOST_ONCE);

            assertEquals(Set.of("v3"), awaitPayloads(shared, 1));
        } finally {
            broker.shutdown();
        }
    }

    private static Set<String> awaitPayloads(RawMqttClient client, int count) {
        Set<String> payloads = new HashSet<>();
        for (int i = 0; i < count; i++) {
            MqttPublishMessage message = client.awaitPublish(TIMEOUT);
            assertNotNull(message, "missing publish #" + i);
            try {
                payloads.add(new String(payloadBytes(message), StandardCharsets.UTF_8));
            } finally {
                ReferenceCountUtil.release(message);
            }
        }
        return payloads;
    }

    private static void assertNoPublish(RawMqttClient client) {
        MqttPublishMessage message = client.awaitPublish(Duration.ofSeconds(1));
        if (message != null) {
            ReferenceCountUtil.release(message);
        }
        assertNull(message, "unexpected shared publish");
    }

    private static byte[] payloadBytes(MqttPublishMessage message) {
        byte[] bytes = new byte[message.payload().readableBytes()];
        message.payload().getBytes(message.payload().readerIndex(), bytes);
        return bytes;
    }

    private static Set<String> union(Set<String> first, Set<String> second) {
        Set<String> all = new HashSet<>(first);
        all.addAll(second);
        return all;
    }

    private static boolean disjoint(Set<String> first, Set<String> second) {
        for (String value : first) {
            if (second.contains(value)) {
                return false;
            }
        }
        return true;
    }

    private static void awaitStatus(MqttConfiguration config, String clientId, SessionStatus status) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            ReceiveContext<?> context = NamespaceContextHolder.get(
                    config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                    .getContext();
            MqttSession session = context == null ? null
                    : context.getSessionRegistry().get(clientId);
            if (session != null && session.getStatus() == status) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting for " + clientId, e);
            }
        }
        throw new AssertionError("session " + clientId + " not " + status);
    }
}
