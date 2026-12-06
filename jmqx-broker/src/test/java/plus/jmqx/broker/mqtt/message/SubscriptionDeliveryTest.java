package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriptionDeliveryTest {

    private static final int SUBSCRIPTION_IDENTIFIER =
            MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value();

    @Test
    void mergesOverlappingSubscriptionsForOneSession() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("sub");
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.putSubscription(subscription("a/#", MqttQoS.AT_MOST_ONCE, false, false, 1));
        session.putSubscription(subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, true, 2));
        Set<SubscribeTopic> matches = Set.of(
                new SubscribeTopic("a/#", MqttQoS.AT_MOST_ONCE, session),
                new SubscribeTopic("a/b", MqttQoS.EXACTLY_ONCE, session));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                matches, "other", MqttQoS.EXACTLY_ONCE, true);

        assertEquals(1, deliveries.size());
        SubscriptionDelivery.Delivery delivery = deliveries.get(0);
        // 下发 QoS 取决于会话索引中的授予 QoS，而非 TopicRegistry 匹配项的 QoS
        assertEquals(MqttQoS.AT_LEAST_ONCE, delivery.qos());
        assertTrue(delivery.retain());
        assertEquals(Set.of(1, 2), delivery.identifiers());
        assertEquals(2, delivery.extraProperties().getProperties(SUBSCRIPTION_IDENTIFIER).size());
        // INIT 会话不是 ONLINE，不应占用报文标识
        assertEquals(0, delivery.packetId());
    }

    @Test
    void planCombinesWithWrapWithoutDuplicatingSourceProperties() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("combo");
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.putSubscription(subscription("c/#", MqttQoS.AT_LEAST_ONCE, false, true, 1));
        session.putSubscription(subscription("c/t", MqttQoS.AT_LEAST_ONCE, false, false, 2));
        Set<SubscribeTopic> matches = Set.of(
                new SubscribeTopic("c/#", MqttQoS.AT_LEAST_ONCE, session),
                new SubscribeTopic("c/t", MqttQoS.AT_LEAST_ONCE, session));
        MqttProperties sourceProperties = new MqttProperties();
        sourceProperties.add(new MqttProperties.UserProperty("k", "v"));
        // 客户端注入的订阅标识必须被剥离，只保留 broker 追加的标识
        sourceProperties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER, 9));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 7, "c/t", Unpooled.wrappedBuffer(new byte[]{1}), sourceProperties);

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                matches, "other", MqttQoS.AT_LEAST_ONCE, true);
        SubscriptionDelivery.Delivery delivery = deliveries.get(0);
        MqttPublishMessage wrapped = MessageUtils.wrapPublishMessage(source, delivery.qos(),
                delivery.packetId(), MqttVersion.MQTT_5.protocolLevel(), delivery.retain(),
                delivery.extraProperties());
        try {
            assertEquals(1, wrapped.variableHeader().properties()
                    .getProperties(MqttProperties.MqttPropertyType.USER_PROPERTY.value()).size());
            assertEquals(Set.of(1, 2), subscriptionIds(wrapped.variableHeader().properties()));
            assertTrue(wrapped.fixedHeader().isRetain());
        } finally {
            MessageUtils.safeRelease(wrapped);
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void noLocalSkipsPublisherAndStaleIndexIsIgnored() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("self");
        session.putSubscription(subscription("n/l", MqttQoS.AT_MOST_ONCE, true, false, null));
        Set<SubscribeTopic> matches = Set.of(new SubscribeTopic("n/l", MqttQoS.AT_MOST_ONCE, session),
                new SubscribeTopic("missing", MqttQoS.AT_MOST_ONCE, session));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                matches, "self", MqttQoS.AT_MOST_ONCE, false);
        assertTrue(deliveries.isEmpty());
    }

    @Test
    void noLocalWithDifferentPublisherStillDelivers() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("self");
        session.putSubscription(subscription("n/l", MqttQoS.AT_LEAST_ONCE, true, false, null));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("n/l", MqttQoS.AT_LEAST_ONCE, session)),
                "other", MqttQoS.AT_LEAST_ONCE, false);
        assertEquals(1, deliveries.size());
    }

    @Test
    void staleOnlyMatchYieldsNoDelivery() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("stale");

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("missing", MqttQoS.AT_MOST_ONCE, session)),
                "other", MqttQoS.AT_MOST_ONCE, false);
        assertTrue(deliveries.isEmpty());
    }

    @Test
    void destroyedSessionIsSkipped() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("gone");
        session.setStatus(SessionStatus.DESTROYED);
        session.putSubscription(subscription("d/t", MqttQoS.AT_MOST_ONCE, false, false, null));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("d/t", MqttQoS.AT_MOST_ONCE, session)),
                "other", MqttQoS.AT_MOST_ONCE, false);
        assertTrue(deliveries.isEmpty());
    }

    @Test
    void multipleSessionsProduceOneDeliveryEach() {
        MqttSession first = MqttConnection.init(null, null).currentSession();
        first.setClientId("first");
        first.putSubscription(subscription("m/#", MqttQoS.AT_MOST_ONCE, false, false, null));
        MqttSession second = MqttConnection.init(null, null).currentSession();
        second.setClientId("second");
        second.putSubscription(subscription("m/#", MqttQoS.AT_MOST_ONCE, false, false, null));
        Set<SubscribeTopic> matches = Set.of(
                new SubscribeTopic("m/#", MqttQoS.AT_MOST_ONCE, first),
                new SubscribeTopic("m/t", MqttQoS.AT_MOST_ONCE, first),
                new SubscribeTopic("m/#", MqttQoS.AT_MOST_ONCE, second));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                matches, "other", MqttQoS.AT_MOST_ONCE, false);

        assertEquals(2, deliveries.size());
        Set<String> clientIds = deliveries.stream()
                .map(delivery -> delivery.session().getClientId())
                .collect(Collectors.toSet());
        assertEquals(Set.of("first", "second"), clientIds);
    }

    @Test
    void qos0OnlineDeliveryHasNoPacketId() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("online-qos0");
        session.setStatus(SessionStatus.ONLINE);
        session.putSubscription(subscription("q/0", MqttQoS.AT_MOST_ONCE, false, false, null));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("q/0", MqttQoS.AT_MOST_ONCE, session)),
                "other", MqttQoS.AT_MOST_ONCE, false);

        assertEquals(1, deliveries.size());
        assertEquals(0, deliveries.get(0).packetId());
    }

    @Test
    void packetIdExhaustionSkipsDelivery() {
        MqttSession session = new MqttSession() {
            @Override
            public int generateMessageId() {
                return -1;
            }
        };
        session.setClientId("exhausted");
        session.setStatus(SessionStatus.ONLINE);
        session.putSubscription(subscription("p/x", MqttQoS.AT_LEAST_ONCE, false, false, null));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("p/x", MqttQoS.AT_LEAST_ONCE, session)),
                "other", MqttQoS.AT_LEAST_ONCE, false);

        // 在线 QoS>0 投递需要占用报文标识；耗尽时必须跳过该会话而不是发送 packetId=0
        assertTrue(deliveries.isEmpty());
    }

    @Test
    void rapWithoutPublishRetainKeepsRetainFalse() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("rap");
        session.putSubscription(subscription("r/t", MqttQoS.AT_MOST_ONCE, false, true, null));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("r/t", MqttQoS.AT_MOST_ONCE, session)),
                "other", MqttQoS.AT_MOST_ONCE, false);

        assertEquals(1, deliveries.size());
        assertFalse(deliveries.get(0).retain());
    }

    @Test
    void duplicateIdentifierAcrossFiltersDedupes() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("dup");
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.putSubscription(subscription("x/#", MqttQoS.AT_MOST_ONCE, false, false, 7));
        session.putSubscription(subscription("x/y", MqttQoS.AT_MOST_ONCE, false, false, 7));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("x/#", MqttQoS.AT_MOST_ONCE, session),
                        new SubscribeTopic("x/y", MqttQoS.AT_MOST_ONCE, session)),
                "other", MqttQoS.AT_MOST_ONCE, false);

        assertEquals(1, deliveries.size());
        assertEquals(Set.of(7), deliveries.get(0).identifiers());
        assertEquals(1, deliveries.get(0).extraProperties().getProperties(SUBSCRIPTION_IDENTIFIER).size());
    }

    @Test
    void v3DeliveryHasNoExtraPropertiesAndWrapDropsSourceProperties() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("v3");
        session.setProtocolVersion(MqttVersion.MQTT_3_1_1.protocolLevel());
        session.putSubscription(subscription("v/t", MqttQoS.AT_LEAST_ONCE, false, false, 5));
        MqttProperties sourceProperties = new MqttProperties();
        sourceProperties.add(new MqttProperties.UserProperty("k", "v"));
        sourceProperties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER, 9));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 3, "v/t", Unpooled.wrappedBuffer(new byte[]{1}), sourceProperties);

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("v/t", MqttQoS.AT_LEAST_ONCE, session)),
                "other", MqttQoS.AT_LEAST_ONCE, false);
        SubscriptionDelivery.Delivery delivery = deliveries.get(0);
        MqttPublishMessage wrapped = MessageUtils.wrapPublishMessage(source, delivery.qos(),
                delivery.packetId(), MqttVersion.MQTT_3_1_1.protocolLevel(), delivery.retain(),
                delivery.extraProperties());
        try {
            assertSame(MqttProperties.NO_PROPERTIES, delivery.extraProperties());
            assertSame(MqttProperties.NO_PROPERTIES, wrapped.variableHeader().properties());
        } finally {
            MessageUtils.safeRelease(wrapped);
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void planForSubscriptionComputesQosRetainAndIdentifier() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("shared");
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        Subscription subscription = subscription("$share/g/t", MqttQoS.AT_LEAST_ONCE,
                false, true, 7);

        SubscriptionDelivery.Delivery delivery = SubscriptionDelivery.planForSubscription(
                session, subscription, MqttQoS.EXACTLY_ONCE, true);

        assertEquals(MqttQoS.AT_LEAST_ONCE, delivery.qos());
        assertTrue(delivery.retain());
        assertEquals(Set.of(7), delivery.identifiers());
        assertTrue(delivery.packetId() > 0);

        session.setStatus(SessionStatus.OFFLINE);
        assertNull(SubscriptionDelivery.planForSubscription(
                session, subscription, MqttQoS.AT_LEAST_ONCE, false));
    }

    private static Subscription subscription(String filter, MqttQoS qos, boolean noLocal,
                                             boolean rap, Integer identifier) {
        return new Subscription(filter, qos, noLocal, rap,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, identifier);
    }

    private static Set<Integer> subscriptionIds(MqttProperties properties) {
        return properties.getProperties(SUBSCRIPTION_IDENTIFIER).stream()
                .map(property -> ((MqttProperties.IntegerProperty) property).value())
                .collect(Collectors.toSet());
    }
}
