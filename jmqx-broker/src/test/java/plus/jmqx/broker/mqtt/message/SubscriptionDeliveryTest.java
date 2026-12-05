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
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriptionDeliveryTest {

    @Test
    void mergesOverlappingSubscriptionsForOneSession() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("sub");
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.putSubscription(new Subscription("a/#", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 1));
        session.putSubscription(new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 2));
        Set<SubscribeTopic> matches = Set.of(
                new SubscribeTopic("a/#", MqttQoS.AT_MOST_ONCE, session),
                new SubscribeTopic("a/b", MqttQoS.EXACTLY_ONCE, session));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE, 7,
                "a/b", Unpooled.wrappedBuffer(new byte[]{1}));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                matches, "other", source.fixedHeader().qosLevel(), true,
                source.variableHeader().properties());
        MessageUtils.safeRelease(source);
        assertEquals(1, deliveries.size());
        SubscriptionDelivery.Delivery delivery = deliveries.get(0);
        // 下发 QoS 取决于会话索引中的授予 QoS，而非 TopicRegistry 匹配项的 QoS
        assertEquals(MqttQoS.AT_LEAST_ONCE, delivery.qos());
        assertTrue(delivery.retain());
        assertEquals(Set.of(1, 2), delivery.identifiers());
        assertEquals(2, delivery.properties()
                .getProperties(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()).size());
        // INIT 会话不是 ONLINE，不应占用报文标识
        assertEquals(0, delivery.packetId());
    }

    @Test
    void noLocalSkipsPublisherAndStaleIndexIsIgnored() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("self");
        session.putSubscription(new Subscription("n/l", MqttQoS.AT_MOST_ONCE, true, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        Set<SubscribeTopic> matches = Set.of(new SubscribeTopic("n/l", MqttQoS.AT_MOST_ONCE, session),
                new SubscribeTopic("missing", MqttQoS.AT_MOST_ONCE, session));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                matches, "self", MqttQoS.AT_MOST_ONCE, false, MqttProperties.NO_PROPERTIES);
        assertTrue(deliveries.isEmpty());
    }

    @Test
    void v3DeliveryDropsSourceAndIdentifierProperties() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("v3");
        session.setProtocolVersion(MqttVersion.MQTT_3_1_1.protocolLevel());
        session.putSubscription(new Subscription("v/t", MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 5));
        MqttProperties sourceProperties = new MqttProperties();
        sourceProperties.add(new MqttProperties.UserProperty("k", "v"));
        sourceProperties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 9));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 3, "v/t", Unpooled.wrappedBuffer(new byte[]{1}), sourceProperties);

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                Set.of(new SubscribeTopic("v/t", MqttQoS.AT_LEAST_ONCE, session)),
                "other", MqttQoS.AT_LEAST_ONCE, false,
                source.variableHeader().properties());
        MessageUtils.safeRelease(source);

        assertEquals(1, deliveries.size());
        assertSame(MqttProperties.NO_PROPERTIES, deliveries.get(0).properties());
    }
}
