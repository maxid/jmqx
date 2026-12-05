package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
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
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.WILDCARD_SUBSCRIPTION_AVAILABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(90)
class Mqtt5SubscriptionOptionsTest {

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
        config.getClusterConfig().setNamespace("jmqx-v5-sub-options-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static MqttSubscriptionOption option(MqttQoS qos, boolean noLocal, boolean rap,
                                                 MqttSubscriptionOption.RetainedHandlingPolicy policy) {
        return new MqttSubscriptionOption(qos, noLocal, rap, policy);
    }

    private static MqttProperties identifier(int value) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER.value(), value));
        return properties;
    }

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        MqttProperties.MqttProperty<?> property = properties.getProperty(type.value());
        assertNotNull(property, "missing property: " + type);
        return assertInstanceOf(MqttProperties.IntegerProperty.class, property,
                "not an integer property: " + type).value();
    }

    private static Set<Integer> subscriptionIdentifiers(MqttPublishMessage message) {
        return message.variableHeader().properties()
                .getProperties(SUBSCRIPTION_IDENTIFIER.value()).stream()
                .map(property -> ((MqttProperties.IntegerProperty) property).value())
                .collect(Collectors.toSet());
    }

    private static MqttSession findSession(MqttConfiguration config, String clientId) {
        ReceiveContext<?> context = NamespaceContextHolder.get(
                config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode()).getContext();
        return context == null ? null : context.getSessionRegistry().get(clientId);
    }

    private static void awaitStatus(MqttConfiguration config, String clientId, SessionStatus status) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            MqttSession session = findSession(config, clientId);
            if (session != null && session.getStatus() == status) {
                return;
            }
            sleep(10);
        }
        throw new AssertionError("session " + clientId + " not " + status);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static MqttPublishMessage receivePayload(RawMqttClient client, String payload) {
        MqttPublishMessage message = client.awaitPublishPayload(payload, TIMEOUT);
        assertNotNull(message, "missing publish payload: " + payload);
        return message;
    }

    @Test
    void overlappingSubscriptionsMergeWithMaxQosAndIdentifiers() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "opt-overlap", true, 0, null);
            subscriber.subscribeAndAwait("a/#", option(MqttQoS.AT_MOST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(1));
            subscriber.subscribeAndAwait("a/b", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(2));
            publisher.connect(MqttVersion.MQTT_5, "opt-pub", true, 0, null);
            publisher.publishAndAwaitAck("a/b", "one", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage received = receivePayload(subscriber, "one");
            try {
                assertEquals(MqttQoS.AT_LEAST_ONCE, received.fixedHeader().qosLevel());
                assertEquals(Set.of(1, 2), subscriptionIdentifiers(received));
            } finally {
                ReferenceCountUtil.release(received);
            }
            assertNull(subscriber.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void noLocalSuppressesOwnPublish() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient self = new RawMqttClient(config.getPort());
             RawMqttClient other = new RawMqttClient(config.getPort())) {
            self.connect(MqttVersion.MQTT_5, "nl-self", true, 0, null);
            self.subscribeAndAwait("nl/topic", option(MqttQoS.AT_LEAST_ONCE, true, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            other.connect(MqttVersion.MQTT_5, "nl-other", true, 0, null);
            other.subscribeAndAwait("nl/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);

            self.publishAndAwaitAck("nl/topic", "self-msg", MqttQoS.AT_LEAST_ONCE);

            assertNull(self.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
            MqttPublishMessage received = receivePayload(other, "self-msg");
            ReferenceCountUtil.release(received);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void retainAsPublishedControlsRetainFlag() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient rap = new RawMqttClient(config.getPort());
             RawMqttClient noRap = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            rap.connect(MqttVersion.MQTT_5, "rap-on", true, 0, null);
            rap.subscribeAndAwait("rap/topic", option(MqttQoS.AT_LEAST_ONCE, false, true,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            noRap.connect(MqttVersion.MQTT_5, "rap-off", true, 0, null);
            noRap.subscribeAndAwait("rap/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "rap-pub", true, 0, null);

            int messageId = publisher.publish("rap/topic", "rap-msg".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, MqttProperties.NO_PROPERTIES, true);
            publisher.awaitPubAck(messageId);

            MqttPublishMessage withRetain = receivePayload(rap, "rap-msg");
            MqttPublishMessage withoutRetain = receivePayload(noRap, "rap-msg");
            try {
                assertTrue(withRetain.fixedHeader().isRetain());
                assertFalse(withoutRetain.fixedHeader().isRetain());
            } finally {
                ReferenceCountUtil.release(withRetain);
                ReferenceCountUtil.release(withoutRetain);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void retainHandlingControlsRetainedDelivery() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient rh0 = new RawMqttClient(config.getPort());
             RawMqttClient rh1 = new RawMqttClient(config.getPort());
             RawMqttClient rh2 = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "rh-pub", true, 0, null);
            int messageId = publisher.publish("rh/topic", "rh-msg".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, MqttProperties.NO_PROPERTIES, true);
            publisher.awaitPubAck(messageId);

            rh0.connect(MqttVersion.MQTT_5, "rh-0", true, 0, null);
            rh0.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            ReferenceCountUtil.release(receivePayload(rh0, "rh-msg"));
            rh0.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            ReferenceCountUtil.release(receivePayload(rh0, "rh-msg"));

            rh1.connect(MqttVersion.MQTT_5, "rh-1", true, 0, null);
            rh1.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS),
                    MqttProperties.NO_PROPERTIES);
            ReferenceCountUtil.release(receivePayload(rh1, "rh-msg"));
            rh1.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS),
                    MqttProperties.NO_PROPERTIES);
            assertNull(rh1.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));

            rh2.connect(MqttVersion.MQTT_5, "rh-2", true, 0, null);
            rh2.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            assertNull(rh2.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void subscriptionIdentifierAppearsOnPublish() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "id-sub", true, 0, null);
            subscriber.subscribeAndAwait("id/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(7));
            publisher.connect(MqttVersion.MQTT_5, "id-pub", true, 0, null);
            publisher.publishAndAwaitAck("id/topic", "id-msg", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage received = receivePayload(subscriber, "id-msg");
            try {
                assertEquals(7, intProperty(received.variableHeader().properties(), SUBSCRIPTION_IDENTIFIER));
            } finally {
                ReferenceCountUtil.release(received);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void connAckAdvertisesWildcardAndSubscriptionIdentifier() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "opt-connack", true, 0, null);
            MqttProperties properties = ack.variableHeader().properties();
            assertEquals(1, intProperty(properties, WILDCARD_SUBSCRIPTION_AVAILABLE));
            assertEquals(1, intProperty(properties, SUBSCRIPTION_IDENTIFIER_AVAILABLE));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void v3OverlapIsMergedWithoutProperties() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_3_1_1, "v3-sub", true, 0, null);
            subscriber.subscribeAndAwait("v3/#", MqttQoS.AT_MOST_ONCE);
            subscriber.subscribeAndAwait("v3/t", MqttQoS.AT_LEAST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "v3-pub", true, 0, null);
            publisher.publishAndAwaitAck("v3/t", "v3-msg", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage received = receivePayload(subscriber, "v3-msg");
            try {
                assertEquals(MqttQoS.AT_LEAST_ONCE, received.fixedHeader().qosLevel());
                assertTrue(received.variableHeader().properties() == null
                        || received.variableHeader().properties().listAll().isEmpty());
            } finally {
                ReferenceCountUtil.release(received);
            }
            assertNull(subscriber.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void offlineReconnectReceivesSingleMergedMessage() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient first = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "off-merge", true, 30, null);
            first.subscribeAndAwait("off/#", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(1));
            first.subscribeAndAwait("off/t", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(2));
            first.close();
            awaitStatus(config, "off-merge", SessionStatus.OFFLINE);

            publisher.connect(MqttVersion.MQTT_5, "off-pub", true, 0, null);
            publisher.publishAndAwaitAck("off/t", "off-msg", MqttQoS.AT_LEAST_ONCE);

            try (RawMqttClient resumed = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, "off-merge", false, 30, null);
                assertTrue(ack.variableHeader().isSessionPresent());
                MqttPublishMessage received = receivePayload(resumed, "off-msg");
                try {
                    assertEquals(MqttQoS.AT_LEAST_ONCE, received.fixedHeader().qosLevel());
                    assertEquals(Set.of(1, 2), subscriptionIdentifiers(received));
                } finally {
                    ReferenceCountUtil.release(received);
                }
                assertNull(resumed.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void qos2PubRelFanOutIsMerged() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "q2-sub", true, 0, null);
            subscriber.subscribeAndAwait("q2/#", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            subscriber.subscribeAndAwait("q2/t", option(MqttQoS.EXACTLY_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "q2-pub", true, 0, null);

            publisher.publishQos2AndAwaitComplete("q2/t", "q2-msg");

            MqttPublishMessage received = receivePayload(subscriber, "q2-msg");
            try {
                assertEquals(MqttQoS.EXACTLY_ONCE, received.fixedHeader().qosLevel());
            } finally {
                ReferenceCountUtil.release(received);
            }
            assertNull(subscriber.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void invalidSubscriptionIdentifierDisconnectsWithProtocolError() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "invalid-id", true, 0, null);
            client.write(MqttMessageBuilders.subscribe()
                    .messageId(1)
                    .addSubscription("bad/topic", option(MqttQoS.AT_MOST_ONCE, false, false,
                            MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE))
                    .properties(identifier(0))
                    .build());

            MqttMessage disconnect = client.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.DISCONNECT, TIMEOUT);
            assertNotNull(disconnect);
            int reason = ((MqttReasonCodeAndPropertiesVariableHeader) disconnect.variableHeader())
                    .reasonCode() & 0xFF;
            assertEquals(0x82, reason);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void resubscribeWithoutIdentifierClearsOldIdentifier() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "rs-sub", true, 0, null);
            subscriber.subscribeAndAwait("rs/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(5));
            subscriber.subscribeAndAwait("rs/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "rs-pub", true, 0, null);
            publisher.publishAndAwaitAck("rs/topic", "rs-msg", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage received = receivePayload(subscriber, "rs-msg");
            try {
                assertTrue(subscriptionIdentifiers(received).isEmpty());
            } finally {
                ReferenceCountUtil.release(received);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void duplicateFilterInSingleSubscribePacketUsesLastOption() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "dup-sub", true, 0, null);
            subscriber.write(MqttMessageBuilders.subscribe()
                    .messageId(1)
                    .addSubscription("dup/topic", option(MqttQoS.AT_MOST_ONCE, false, false,
                            MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE))
                    .addSubscription("dup/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                            MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE))
                    .properties(MqttProperties.NO_PROPERTIES)
                    .build());
            MqttSubAckMessage ack = (MqttSubAckMessage) subscriber.awaitMessage(
                    m -> m instanceof MqttSubAckMessage
                            && ((MqttSubAckMessage) m).variableHeader().messageId() == 1, TIMEOUT);
            assertNotNull(ack);
            assertEquals(2, ack.payload().grantedQoSLevels().size());
            assertEquals(0, ack.payload().grantedQoSLevels().get(0));
            assertEquals(1, ack.payload().grantedQoSLevels().get(1));

            publisher.connect(MqttVersion.MQTT_5, "dup-pub", true, 0, null);
            publisher.publishAndAwaitAck("dup/topic", "dup-msg", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage received = receivePayload(subscriber, "dup-msg");
            try {
                assertEquals(MqttQoS.AT_LEAST_ONCE, received.fixedHeader().qosLevel());
            } finally {
                ReferenceCountUtil.release(received);
            }
            assertNull(subscriber.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }
}
