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
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttUnsubAckMessage;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CORRELATION_DATA;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REASON_STRING;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RESPONSE_INFORMATION;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RESPONSE_TOPIC;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.USER_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MQTT 5 属性持久化与诊断原因码网络闭环测试
 *
 * @author maxid
 * @since 2026/12/6
 */
@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(120)
class Mqtt5PropertyPersistenceTest {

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
        config.setReasonStringEnabled(true);
        config.setServerUserProperties(Map.of("server", "jmqx"));
        config.getClusterConfig().setNamespace("jmqx-v5-props-" + UUID.randomUUID());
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

    private static MqttProperties fullProperties() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(PAYLOAD_FORMAT_INDICATOR.value(), 1));
        properties.add(new MqttProperties.StringProperty(CONTENT_TYPE.value(), "application/json"));
        properties.add(new MqttProperties.StringProperty(RESPONSE_TOPIC.value(), "r/topic"));
        properties.add(new MqttProperties.BinaryProperty(CORRELATION_DATA.value(), new byte[]{1, 2}));
        properties.add(new MqttProperties.UserProperty("trace", "a"));
        properties.add(new MqttProperties.UserProperty("trace", "b"));
        return properties;
    }

    private static MqttProperties withExpiry(MqttProperties properties, int seconds) {
        properties.add(new MqttProperties.IntegerProperty(
                PUBLICATION_EXPIRY_INTERVAL.value(), seconds));
        return properties;
    }

    private static MqttProperties requestProperty(MqttProperties.MqttPropertyType type, int value) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(type.value(), value));
        return properties;
    }

    private static MqttPublishMessage receive(RawMqttClient client, String payload) {
        MqttPublishMessage message = client.awaitPublishPayload(payload, TIMEOUT);
        assertNotNull(message, "missing publish: " + payload);
        return message;
    }

    private static void assertNoPublish(RawMqttClient client, String topic, Duration timeout) {
        MqttPublishMessage message = client.awaitPublish(topic, timeout);
        if (message != null) {
            ReferenceCountUtil.release(message);
        }
        assertNull(message, "unexpected publish: " + topic);
    }

    private static int replyReason(MqttMessage message) {
        Object header = message.variableHeader();
        if (header instanceof MqttPubReplyMessageVariableHeader reply) {
            return reply.reasonCode() & 0xFF;
        }
        return 0x00;
    }

    private static MqttMessage awaitPubReply(RawMqttClient client, MqttMessageType type,
                                             int messageId) {
        MqttMessage message = client.awaitMessage(msg -> {
            if (msg.fixedHeader().messageType() != type) {
                return false;
            }
            Object header = msg.variableHeader();
            return header instanceof MqttMessageIdVariableHeader id
                    && id.messageId() == messageId;
        }, TIMEOUT);
        assertNotNull(message, type + " timeout: " + messageId);
        return message;
    }

    private static MqttProperties.MqttProperty<?> property(MqttProperties properties,
                                                           MqttProperties.MqttPropertyType type) {
        return properties == null ? null : properties.getProperty(type.value());
    }

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        MqttProperties.MqttProperty<?> property = property(properties, type);
        assertTrue(property instanceof MqttProperties.IntegerProperty,
                "missing integer property: " + type);
        return ((MqttProperties.IntegerProperty) property).value();
    }

    private static String stringProperty(MqttProperties properties,
                                         MqttProperties.MqttPropertyType type) {
        MqttProperties.MqttProperty<?> property = property(properties, type);
        assertTrue(property instanceof MqttProperties.StringProperty,
                "missing string property: " + type);
        return ((MqttProperties.StringProperty) property).value();
    }

    private static byte[] binaryProperty(MqttProperties properties,
                                         MqttProperties.MqttPropertyType type) {
        MqttProperties.MqttProperty<?> property = property(properties, type);
        assertTrue(property instanceof MqttProperties.BinaryProperty,
                "missing binary property: " + type);
        return ((MqttProperties.BinaryProperty) property).value();
    }

    private static List<MqttProperties.UserProperty> userProperties(MqttProperties properties) {
        if (properties == null) {
            return List.of();
        }
        return properties.getProperties(USER_PROPERTY.value()).stream()
                .filter(MqttProperties.UserProperty.class::isInstance)
                .map(MqttProperties.UserProperty.class::cast)
                .toList();
    }

    private static void assertUserProperty(MqttProperties.UserProperty property,
                                           String key, String value) {
        assertEquals(key, property.value().key);
        assertEquals(value, property.value().value);
    }

    private static void assertExpiryRemaining(MqttProperties properties, int min, int max) {
        int expiry = intProperty(properties, PUBLICATION_EXPIRY_INTERVAL);
        assertTrue(expiry >= min && expiry <= max,
                "PUBLICATION_EXPIRY_INTERVAL out of range [" + min + ", " + max + "]: " + expiry);
    }

    private static void assertNoDiagnostics(MqttMessage ack) {
        Object header = ack.variableHeader();
        assertTrue(header instanceof MqttPubReplyMessageVariableHeader,
                "expected MQTT 5 PUBACK variable header");
        MqttProperties properties = ((MqttPubReplyMessageVariableHeader) header).properties();
        assertTrue(properties == null || properties.isEmpty(),
                "diagnostics must be suppressed: " + properties);
        assertNull(property(properties, REASON_STRING));
        assertTrue(userProperties(properties).isEmpty(), "unexpected user properties");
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
                throw new AssertionError("interrupted while waiting for session " + clientId
                        + " to become " + status, e);
            }
        }
        throw new AssertionError("session " + clientId + " not " + status);
    }

    @Test
    void retainedMessageKeepsFullProperties() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient subscriber = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "props-retain-pub", true, 0, null);
            int messageId = publisher.publish("props/retain",
                    "retained".getBytes(StandardCharsets.UTF_8), MqttQoS.AT_LEAST_ONCE,
                    withExpiry(fullProperties(), 30), true);
            publisher.awaitPubAck(messageId);

            subscriber.connect(MqttVersion.MQTT_5, "props-retain-sub", true, 0, null);
            subscriber.subscribeAndAwait("props/retain", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            MqttPublishMessage message = receive(subscriber, "retained");
            try {
                MqttProperties properties = message.variableHeader().properties();
                assertEquals(1, intProperty(properties, PAYLOAD_FORMAT_INDICATOR));
                assertEquals("application/json", stringProperty(properties, CONTENT_TYPE));
                assertEquals("r/topic", stringProperty(properties, RESPONSE_TOPIC));
                assertArrayEquals(new byte[]{1, 2}, binaryProperty(properties, CORRELATION_DATA));
                List<MqttProperties.UserProperty> user = userProperties(properties);
                assertEquals(2, user.size());
                assertUserProperty(user.get(0), "trace", "a");
                assertUserProperty(user.get(1), "trace", "b");
                assertExpiryRemaining(properties, 29, 30);
            } finally {
                ReferenceCountUtil.release(message);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void offlineMessageKeepsFullProperties() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        String clientId = "props-offline";
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, clientId, true, 30, null);
            first.subscribe("props/off", MqttQoS.AT_LEAST_ONCE);
        }
        awaitStatus(config, clientId, SessionStatus.OFFLINE);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient resumed = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "props-offline-pub", true, 0, null);
            publisher.publishAndAwaitAck("props/off", "offline", MqttQoS.AT_LEAST_ONCE,
                    withExpiry(fullProperties(), 30));

            MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, clientId, false, 30, null);
            assertTrue(ack.variableHeader().isSessionPresent());
            MqttPublishMessage message = receive(resumed, "offline");
            try {
                MqttProperties properties = message.variableHeader().properties();
                assertEquals(1, intProperty(properties, PAYLOAD_FORMAT_INDICATOR));
                assertEquals("application/json", stringProperty(properties, CONTENT_TYPE));
                assertEquals("r/topic", stringProperty(properties, RESPONSE_TOPIC));
                assertArrayEquals(new byte[]{1, 2}, binaryProperty(properties, CORRELATION_DATA));
                List<MqttProperties.UserProperty> user = userProperties(properties);
                assertEquals(2, user.size());
                assertUserProperty(user.get(0), "trace", "a");
                assertUserProperty(user.get(1), "trace", "b");
                assertExpiryRemaining(properties, 29, 30);
            } finally {
                ReferenceCountUtil.release(message);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void zeroExpiryMessageIsNotDeliveredToOnlineSubscriber() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "props-zero-online-sub", true, 0, null);
            subscriber.subscribe("props/zero/online", MqttQoS.AT_LEAST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "props-zero-online-pub", true, 0, null);

            int messageId = publisher.publish("props/zero/online",
                    "expired-online".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, withExpiry(new MqttProperties(), 0));
            publisher.awaitPubAck(messageId);

            assertNoPublish(subscriber, "props/zero/online", Duration.ofSeconds(1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void expiredOfflineMessageIsNotReplayed() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        String clientId = "props-expired-offline";
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, clientId, true, 30, null);
            first.subscribe("props/exp", MqttQoS.AT_LEAST_ONCE);
        }
        awaitStatus(config, clientId, SessionStatus.OFFLINE);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient resumed = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "props-exp-pub", true, 0, null);
            publisher.publishAndAwaitAck("props/exp", "expired", MqttQoS.AT_LEAST_ONCE,
                    withExpiry(new MqttProperties(), 2));
            Thread.sleep(3000L);

            MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, clientId, false, 30, null);
            assertTrue(ack.variableHeader().isSessionPresent());
            assertNoPublish(resumed, "props/exp", Duration.ofSeconds(1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void expiredRetainedMessageIsNotDelivered() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient subscriber = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "props-rexp-pub", true, 0, null);
            int messageId = publisher.publish("props/rexp",
                    "expired-retained".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, withExpiry(new MqttProperties(), 2), true);
            publisher.awaitPubAck(messageId);
            Thread.sleep(3000L);

            subscriber.connect(MqttVersion.MQTT_5, "props-rexp-sub", true, 0, null);
            subscriber.subscribe("props/rexp", MqttQoS.AT_LEAST_ONCE);
            assertNoPublish(subscriber, "props/rexp", Duration.ofSeconds(1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void noMatchingSubscribersUsesReasonCode() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient subscriber = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "props-nomatch-pub", true, 0, null);
            int unmatched = publisher.publish("props/none",
                    "nobody".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, MqttProperties.NO_PROPERTIES);
            MqttMessage unmatchedAck = awaitPubReply(publisher, MqttMessageType.PUBACK, unmatched);
            assertEquals(0x10, replyReason(unmatchedAck));

            subscriber.connect(MqttVersion.MQTT_5, "props-nomatch-sub", true, 0, null);
            subscriber.subscribe("props/yes", MqttQoS.AT_LEAST_ONCE);

            int matched = publisher.publish("props/yes",
                    "somebody".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, MqttProperties.NO_PROPERTIES);
            MqttMessage matchedAck = awaitPubReply(publisher, MqttMessageType.PUBACK, matched);
            assertEquals(0x00, replyReason(matchedAck));

            MqttPublishMessage message = receive(subscriber, "somebody");
            ReferenceCountUtil.release(message);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void unsubAckReturnsPerFilterReasonCodes() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "props-unsub", true, 0, null);
            client.subscribe("unsub/a", MqttQoS.AT_LEAST_ONCE);

            MqttUnsubAckMessage ack = client.unsubscribeAndAwait(9, "unsub/a", "unsub/missing");
            assertNotNull(ack.payload(), "UNSUBACK payload must carry per-filter reason codes");
            assertEquals(List.of((short) 0x00, (short) 0x11),
                    ack.payload().unsubscribeReasonCodes());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void unknownPubRelUsesPacketIdentifierNotFound() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "props-pubrel", true, 0, null);
            int packetId = 77;
            client.write(new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.PUBREL, false,
                            MqttQoS.AT_LEAST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(packetId)));

            MqttMessage pubComp = awaitPubReply(client, MqttMessageType.PUBCOMP, packetId);
            assertEquals(0x92, replyReason(pubComp));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void expiredQos2MessageIsNotDeliveredOnPubRel() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "props-q2exp-sub", true, 0, null);
            subscriber.subscribe("props/q2exp", MqttQoS.AT_LEAST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "props-q2exp-pub", true, 0, null);

            int messageId = publisher.publish("props/q2exp",
                    "q2expired".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.EXACTLY_ONCE, withExpiry(new MqttProperties(), 2));
            MqttMessage pubRec = awaitPubReply(publisher, MqttMessageType.PUBREC, messageId);
            assertEquals(0x00, replyReason(pubRec));
            Thread.sleep(3000L);

            publisher.write(new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.PUBREL, false,
                            MqttQoS.AT_LEAST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(messageId)));
            MqttMessage pubComp = awaitPubReply(publisher, MqttMessageType.PUBCOMP, messageId);
            assertEquals(0x00, replyReason(pubComp));

            assertNoPublish(subscriber, "props/q2exp", Duration.ofSeconds(1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void connAckCarriesResponseInformationWhenRequested() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setResponseInformation("jmqx-response");
        Bootstrap broker = start(config);
        try (RawMqttClient requested = new RawMqttClient(config.getPort());
             RawMqttClient plain = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = requested.connect(MqttVersion.MQTT_5, "props-resp-req",
                    true, 0, null, requestProperty(REQUEST_RESPONSE_INFORMATION, 1));
            assertEquals("jmqx-response",
                    stringProperty(ack.variableHeader().properties(), RESPONSE_INFORMATION));

            MqttConnAckMessage plainAck = plain.connect(MqttVersion.MQTT_5,
                    "props-resp-plain", true, 0, null);
            assertNull(property(plainAck.variableHeader().properties(), RESPONSE_INFORMATION));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void problemInformationZeroSuppressesAckDiagnostics() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "props-problem-zero", true, 0, null,
                    requestProperty(REQUEST_PROBLEM_INFORMATION, 0));

            MqttProperties publishProperties = new MqttProperties();
            publishProperties.add(new MqttProperties.StringProperty(
                    RESPONSE_TOPIC.value(), "bad/+"));
            int messageId = client.publish("props/bad", "bad".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, publishProperties);

            MqttMessage ack = awaitPubReply(client, MqttMessageType.PUBACK, messageId);
            assertEquals(0x90, replyReason(ack));
            assertNoDiagnostics(ack);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void problemInformationDefaultCarriesAckDiagnostics() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            // 未设置 REQUEST_PROBLEM_INFORMATION，MQTT 5 默认为 1
            client.connect(MqttVersion.MQTT_5, "props-problem-default", true, 0, null);

            MqttProperties publishProperties = new MqttProperties();
            publishProperties.add(new MqttProperties.StringProperty(
                    RESPONSE_TOPIC.value(), "bad/+"));
            int messageId = client.publish("props/bad", "bad".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, publishProperties);

            MqttMessage ack = awaitPubReply(client, MqttMessageType.PUBACK, messageId);
            assertEquals(0x90, replyReason(ack));
            Object header = ack.variableHeader();
            assertTrue(header instanceof MqttPubReplyMessageVariableHeader,
                    "expected MQTT 5 PUBACK variable header");
            MqttProperties properties =
                    ((MqttPubReplyMessageVariableHeader) header).properties();
            String reasonString = stringProperty(properties, REASON_STRING);
            assertFalse(reasonString.isEmpty(), "REASON_STRING must not be empty");
            List<MqttProperties.UserProperty> user = userProperties(properties);
            assertTrue(user.stream().anyMatch(userProperty ->
                            "server".equals(userProperty.value().key)
                                    && "jmqx".equals(userProperty.value().value)),
                    "missing server=jmqx user property: " + user);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void ackDiagnosticsAreOmittedWhenPacketWouldExceedClientMaximum() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "props-small-ack", true, 0, null,
                    requestProperty(MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE, 32));
            MqttProperties publishProperties = new MqttProperties();
            publishProperties.add(new MqttProperties.StringProperty(RESPONSE_TOPIC.value(), "bad/+"));
            int messageId = client.publish("props/small/ack", "bad".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, publishProperties);

            MqttMessage ack = awaitPubReply(client, MqttMessageType.PUBACK, messageId);
            assertEquals(0x90, replyReason(ack));
            assertNoDiagnostics(ack);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void invalidResponseTopicIsRejectedAndNotDelivered() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "props-bad-sub", true, 0, null);
            subscriber.subscribe("props/bad", MqttQoS.AT_LEAST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "props-bad-pub", true, 0, null);

            MqttProperties publishProperties = new MqttProperties();
            publishProperties.add(new MqttProperties.StringProperty(
                    RESPONSE_TOPIC.value(), "bad/#"));
            int messageId = publisher.publish("props/bad",
                    "bad".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, publishProperties);

            MqttMessage ack = awaitPubReply(publisher, MqttMessageType.PUBACK, messageId);
            assertEquals(0x90, replyReason(ack));
            assertNoPublish(subscriber, "props/bad", Duration.ofSeconds(1));
        } finally {
            broker.shutdown();
        }
    }
}
