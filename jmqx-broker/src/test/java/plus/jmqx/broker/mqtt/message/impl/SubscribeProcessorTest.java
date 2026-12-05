package plus.jmqx.broker.mqtt.message.impl;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscribeProcessorTest {

    @Test
    void grantedQosIsCappedByServerMaximum() {
        assertEquals(1, SubscribeProcessor.grantedQos(2, 1));
        assertEquals(0, SubscribeProcessor.grantedQos(1, 0));
        assertEquals(2, SubscribeProcessor.grantedQos(2, 2));
    }

    @Test
    void reasonCodeClassificationAcceptsOnlyGrantedQos() {
        assertTrue(SubscribeProcessor.isGrantedReasonCode(0));
        assertTrue(SubscribeProcessor.isGrantedReasonCode(1));
        assertTrue(SubscribeProcessor.isGrantedReasonCode(2));
        assertFalse(SubscribeProcessor.isGrantedReasonCode(-121)); // v5 0x87
        assertFalse(SubscribeProcessor.isGrantedReasonCode(-128)); // v3 0x80
        assertFalse(SubscribeProcessor.isGrantedReasonCode(3));
    }

    @Test
    void evaluateSubscriptionsCapsGrantedQos() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        AclManager aclManager = (s, t, a) -> true;
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("a/b", MqttQoS.EXACTLY_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, 0, -121, 1);

        assertEquals(List.of(1), result.reasonCodes());
        assertEquals(1, result.topics().size());
        assertEquals(1, result.topics().iterator().next().getQoS().value());
    }

    @Test
    void evaluateSubscriptionsKeepsDenyCodeForMixedAcl() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        AclManager aclManager = (s, t, a) -> !"deny".equals(t);
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("allow", MqttQoS.EXACTLY_ONCE),
                new MqttTopicSubscription("deny", MqttQoS.EXACTLY_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, 0, -121, 1);

        assertEquals(List.of(1, -121), result.reasonCodes());
        assertEquals(1, result.topics().size());
        SubscribeTopic topic = result.topics().iterator().next();
        assertEquals("allow", topic.getTopicFilter());
        assertEquals(1, topic.getQoS().value());
    }

    @Test
    void canApplySubscribeRequiresOnlineGeneration() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setStatus(SessionStatus.ONLINE);
        long generation = session.getGeneration();
        assertTrue(SubscribeProcessor.canApplySubscribe(session, generation));

        session.setGeneration(generation + 1);
        assertFalse(SubscribeProcessor.canApplySubscribe(session, generation));

        session.setStatus(SessionStatus.DESTROYED);
        assertFalse(SubscribeProcessor.canApplySubscribe(session, generation + 1));
    }

    @Test
    void qosZeroRetainedDeliveryUsesNoPacketId() {
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(
                true, MqttQoS.EXACTLY_ONCE, 7, "t/r", Unpooled.wrappedBuffer(new byte[]{1}));
        RetainMessage retain;
        try {
            retain = RetainMessage.of(source);
        } finally {
            MessageUtils.safeRelease(source);
        }
        MqttSession session = MqttConnection.init(null, null).currentSession();
        MqttPublishMessage delivery = retain.toPublishMessage(session, 0);
        try {
            assertEquals(MqttQoS.AT_MOST_ONCE, delivery.fixedHeader().qosLevel());
            assertEquals(0, delivery.variableHeader().packetId());
        } finally {
            MessageUtils.safeRelease(delivery);
        }
    }
}
