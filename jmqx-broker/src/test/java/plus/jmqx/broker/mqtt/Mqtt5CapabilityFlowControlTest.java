package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.support.RawMqttClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.MAXIMUM_QOS;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(60)
class Mqtt5CapabilityFlowControlTest {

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
        config.getClusterConfig().setNamespace("jmqx-v5-caps-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        return ((MqttProperties.IntegerProperty) properties.getProperty(type.value())).value();
    }

    private static int awaitDisconnectReason(RawMqttClient client) {
        MqttMessage message = client.awaitMessage(
                m -> m.fixedHeader().messageType() == MqttMessageType.DISCONNECT, TIMEOUT);
        assertNotNull(message);
        return ((MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader())
                .reasonCode() & 0xFF;
    }

    private static MqttSession awaitSession(MqttConfiguration config, String clientId) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            ReceiveContext<?> context = NamespaceContextHolder.get(
                    config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                    .getContext();
            MqttSession session = context == null ? null : context.getSessionRegistry().get(clientId);
            if (session != null) {
                return session;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new AssertionError("session not found: " + clientId);
    }

    private static byte[] readBytes(MqttPublishMessage message) {
        byte[] bytes = new byte[message.payload().readableBytes()];
        message.payload().getBytes(message.payload().readerIndex(), bytes);
        return bytes;
    }

    @Test
    void connAckAdvertisesConfiguredCapabilities() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setReceiveMaximum(10);
        config.setMaximumQos(1);
        config.setTopicAliasMaximum(4);
        config.setServerKeepAliveSeconds(30L);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "caps-connack", true, 0, null);
            MqttProperties properties = ack.variableHeader().properties();
            assertEquals(1, intProperty(properties, MAXIMUM_QOS));
            assertEquals(10, intProperty(properties, RECEIVE_MAXIMUM));
            assertEquals(4, intProperty(properties, TOPIC_ALIAS_MAXIMUM));
            assertEquals(30, intProperty(properties, SERVER_KEEP_ALIVE));
            assertEquals(4194304, intProperty(properties, MAXIMUM_PACKET_SIZE));
            assertEquals(30L, awaitSession(config, "caps-connack").getKeepalive());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void v3ConnAckHasNoCapabilities() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_3_1_1, "caps-v3", true, 0, null);
            assertTrue(ack.variableHeader().properties() == null
                    || ack.variableHeader().properties().listAll().isEmpty());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void inboundReceiveMaximumExceededDisconnects() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setReceiveMaximum(1);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "caps-receive", true, 0, null);
            client.publish("r/one", "one", MqttQoS.EXACTLY_ONCE);
            client.publish("r/two", "two", MqttQoS.EXACTLY_ONCE);
            assertEquals(0x93, awaitDisconnectReason(client));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void inboundTopicAliasRoutesAndInvalidAliasDisconnects() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setTopicAliasMaximum(4);
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "caps-sub", true, 0, null);
            subscriber.subscribe("alias/topic", MqttQoS.AT_MOST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "caps-pub", true, 0, null);

            MqttProperties aliasOne = new MqttProperties();
            aliasOne.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), 1));
            publisher.publish("alias/topic", "first".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_MOST_ONCE, aliasOne);
            publisher.publish("", "second".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_MOST_ONCE, aliasOne);

            MqttPublishMessage first = subscriber.awaitPublishPayload("first", TIMEOUT);
            MqttPublishMessage second = subscriber.awaitPublishPayload("second", TIMEOUT);
            try {
                assertNotNull(first);
                assertNotNull(second);
                assertEquals("alias/topic", first.variableHeader().topicName());
                assertEquals("alias/topic", second.variableHeader().topicName());
            } finally {
                if (first != null) {
                    ReferenceCountUtil.release(first);
                }
                if (second != null) {
                    ReferenceCountUtil.release(second);
                }
            }

            MqttProperties invalid = new MqttProperties();
            invalid.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), 5));
            publisher.publish("alias/topic", "bad".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_MOST_ONCE, invalid);
            assertEquals(0x94, awaitDisconnectReason(publisher));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void unknownInboundAliasDisconnectsWithProtocolError() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setTopicAliasMaximum(4);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "alias-unknown", true, 0, null);
            MqttProperties alias = new MqttProperties();
            alias.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), 2));
            // 空 topic + 未登记的合法别名（2 <= 上限 4）-> PROTOCOL_ERROR
            client.publish("", "unmapped".getBytes(StandardCharsets.UTF_8), MqttQoS.AT_MOST_ONCE, alias);
            assertEquals(0x82, awaitDisconnectReason(client));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void outboundReceiveMaximumQueuesUntilPubAck() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttProperties clientCaps = new MqttProperties();
            clientCaps.add(new MqttProperties.IntegerProperty(RECEIVE_MAXIMUM.value(), 1));
            subscriber.connect(MqttVersion.MQTT_5, "flow-out-sub", true, 0, null, clientCaps);
            subscriber.subscribe("flow/out", MqttQoS.AT_LEAST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "flow-out-pub", true, 0, null);

            publisher.publishAndAwaitAck("flow/out", "one", MqttQoS.AT_LEAST_ONCE);
            publisher.publishAndAwaitAck("flow/out", "two", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage first = subscriber.awaitPublishPayload("one", TIMEOUT);
            try {
                assertNotNull(first);
                int packetId = first.variableHeader().packetId();

                MqttMessage queued = subscriber.awaitMessage(
                        m -> m instanceof MqttPublishMessage, Duration.ofMillis(300));
                if (queued != null) {
                    ReferenceCountUtil.release(queued);
                }
                assertNull(queued, "second PUBLISH must wait for PUBACK (Receive Maximum=1)");

                subscriber.write(MqttMessageBuilder.publishAckMessage(packetId));
                MqttPublishMessage second = subscriber.awaitPublishPayload("two", TIMEOUT);
                try {
                    assertNotNull(second);
                } finally {
                    if (second != null) {
                        ReferenceCountUtil.release(second);
                    }
                }
            } finally {
                if (first != null) {
                    ReferenceCountUtil.release(first);
                }
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void outboundReceiveMaximumQueuesQos2UntilPubComp() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttProperties clientCaps = new MqttProperties();
            clientCaps.add(new MqttProperties.IntegerProperty(RECEIVE_MAXIMUM.value(), 1));
            subscriber.connect(MqttVersion.MQTT_5, "flow-q2-sub", true, 0, null, clientCaps);
            subscriber.subscribe("flow/q2", MqttQoS.EXACTLY_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "flow-q2-pub", true, 0, null);

            publishQos2(publisher, "flow/q2", "one");
            publishQos2(publisher, "flow/q2", "two");

            MqttPublishMessage first = subscriber.awaitPublishPayload("one", TIMEOUT);
            try {
                assertNotNull(first);
                int packetId = first.variableHeader().packetId();

                MqttMessage queued = subscriber.awaitMessage(
                        m -> m instanceof MqttPublishMessage, Duration.ofMillis(300));
                if (queued != null) {
                    ReferenceCountUtil.release(queued);
                }
                assertNull(queued, "second QoS2 PUBLISH must wait for PUBCOMP (Receive Maximum=1)");

                subscriber.write(MqttMessageBuilder.publishRecMessage(packetId));
                MqttMessage pubRel = subscriber.awaitMessage(
                        m -> m.fixedHeader().messageType() == MqttMessageType.PUBREL, TIMEOUT);
                assertNotNull(pubRel);
                subscriber.write(MqttMessageBuilder.publishCompMessage(packetId));

                MqttPublishMessage second = subscriber.awaitPublishPayload("two", TIMEOUT);
                try {
                    assertNotNull(second);
                } finally {
                    if (second != null) {
                        ReferenceCountUtil.release(second);
                    }
                }
            } finally {
                if (first != null) {
                    ReferenceCountUtil.release(first);
                }
            }
        } finally {
            broker.shutdown();
        }
    }

    /**
     * 以 QoS2 发布并完成 PUBLISH -> PUBREC -> PUBREL -> PUBCOMP
     */
    private static void publishQos2(RawMqttClient publisher, String topic, String payload) {
        int packetId = publisher.publish(topic, payload, MqttQoS.EXACTLY_ONCE);
        MqttMessage pubRec = publisher.awaitMessage(
                m -> m.fixedHeader().messageType() == MqttMessageType.PUBREC, TIMEOUT);
        assertNotNull(pubRec);
        publisher.write(MqttMessageBuilder.publishRelMessage(packetId));
        MqttMessage pubComp = publisher.awaitMessage(
                m -> m.fixedHeader().messageType() == MqttMessageType.PUBCOMP, TIMEOUT);
        assertNotNull(pubComp);
    }

    @Test
    void outboundTopicAliasIsUsedForSecondMessage() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttProperties clientCaps = new MqttProperties();
            clientCaps.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS_MAXIMUM.value(), 4));
            subscriber.connect(MqttVersion.MQTT_5, "caps-out-sub", true, 0, null, clientCaps);
            subscriber.subscribe("out/alias", MqttQoS.AT_MOST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "caps-out-pub", true, 0, null);

            publisher.publish("out/alias", "one", MqttQoS.AT_MOST_ONCE);
            publisher.publish("out/alias", "two", MqttQoS.AT_MOST_ONCE);

            MqttPublishMessage first = subscriber.awaitPublishPayload("one", TIMEOUT);
            MqttPublishMessage second = subscriber.awaitPublishPayload("two", TIMEOUT);
            try {
                assertNotNull(first);
                assertNotNull(second);
                assertEquals("out/alias", first.variableHeader().topicName());
                assertEquals("", second.variableHeader().topicName());
                assertEquals(1, intProperty(first.variableHeader().properties(), TOPIC_ALIAS));
                assertEquals(1, intProperty(second.variableHeader().properties(), TOPIC_ALIAS));
            } finally {
                if (first != null) {
                    ReferenceCountUtil.release(first);
                }
                if (second != null) {
                    ReferenceCountUtil.release(second);
                }
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void willQosAboveMaximumIsRejected() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setMaximumQos(1);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "caps-will-qos", true, 0,
                    new RawMqttClient.WillSpec("will/qos", "gone", MqttQoS.EXACTLY_ONCE,
                            false, 0, null, null, null));
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_QOS_NOT_SUPPORTED,
                    ack.variableHeader().connectReturnCode());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void maximumQosRejectsHigherPublish() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setMaximumQos(1);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "caps-qos", true, 0, null);
            client.publish("qos/topic", "qos2", MqttQoS.EXACTLY_ONCE);
            assertEquals(0x9B, awaitDisconnectReason(client));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void subAckDowngradesToMaximumQos() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setMaximumQos(1);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "caps-suback", true, 0, null);
            MqttSubAckMessage ack = client.subscribeAndAwait("suback/topic", MqttQoS.EXACTLY_ONCE);
            assertEquals(1, (int) ack.payload().grantedQoSLevels().get(0));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void packetLargerThanServerMaximumDisconnects() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setMessageMaxSize(64);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "caps-large", true, 0, null);
            client.publish("large/topic", new byte[200], MqttQoS.AT_MOST_ONCE, MqttProperties.NO_PROPERTIES);
            assertEquals(0x95, awaitDisconnectReason(client));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void outboundMaximumPacketSizeDropsLargeMessages() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttProperties clientCaps = new MqttProperties();
            clientCaps.add(new MqttProperties.IntegerProperty(MAXIMUM_PACKET_SIZE.value(), 64));
            subscriber.connect(MqttVersion.MQTT_5, "caps-out-max", true, 0, null, clientCaps);
            subscriber.subscribe("max/topic", MqttQoS.AT_MOST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "caps-out-pub2", true, 0, null);

            publisher.publish("max/topic", new byte[200], MqttQoS.AT_MOST_ONCE, MqttProperties.NO_PROPERTIES);
            publisher.publish("max/topic", "small", MqttQoS.AT_MOST_ONCE);

            MqttPublishMessage received = subscriber.awaitPublish("max/topic", TIMEOUT);
            try {
                assertNotNull(received);
                assertEquals("small", new String(readBytes(received)));
            } finally {
                if (received != null) {
                    ReferenceCountUtil.release(received);
                }
            }

            MqttMessage oversized = subscriber.awaitMessage(
                    m -> m instanceof MqttPublishMessage p && p.payload().readableBytes() >= 200,
                    Duration.ofMillis(300));
            if (oversized != null) {
                ReferenceCountUtil.release(oversized);
            }
            assertNull(oversized, "oversized PUBLISH must be dropped");
        } finally {
            broker.shutdown();
        }
    }
}
