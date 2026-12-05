package plus.jmqx.broker.mqtt.message.impl;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageIdAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttSubscribePayload;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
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
                aclManager, session, subscriptions, 0, 0, Set.<String>of(), -121, 1, null);

        assertEquals(List.of(1), result.reasonCodes());
        assertEquals(1, result.granted().size());
        assertEquals(1, result.granted().get(0).topic().getQoS().value());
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
                aclManager, session, subscriptions, 0, 0, Set.<String>of(), -121, 1, null);

        assertEquals(List.of(1, -121), result.reasonCodes());
        assertEquals(1, result.granted().size());
        SubscribeTopic topic = result.granted().get(0).topic();
        assertEquals("allow", topic.getTopicFilter());
        assertEquals(1, topic.getQoS().value());
    }

    @Test
    void parseSubscriptionIdentifierAcceptsSingleValidValue() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 42));
        MqttSubscribeMessage message = subscribeMessage(properties);

        SubscribeProcessor.ParsedIdentifier parsed = SubscribeProcessor.parseSubscriptionIdentifier(
                message, MqttVersion.MQTT_5.protocolLevel());

        assertTrue(parsed.valid());
        assertEquals(42, parsed.value());
    }

    @Test
    void parseSubscriptionIdentifierRejectsZeroAndMultiple() {
        MqttProperties zero = new MqttProperties();
        zero.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 0));
        assertFalse(SubscribeProcessor.parseSubscriptionIdentifier(
                subscribeMessage(zero), MqttVersion.MQTT_5.protocolLevel()).valid());

        MqttProperties multiple = new MqttProperties();
        multiple.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 1));
        multiple.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 2));
        assertFalse(SubscribeProcessor.parseSubscriptionIdentifier(
                subscribeMessage(multiple), MqttVersion.MQTT_5.protocolLevel()).valid());
    }

    @Test
    void evaluateSubscriptionsStoresOptionsIdentifierAndExistingFlag() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.putSubscription(new Subscription("old/filter", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        AclManager aclManager = (s, t, a) -> true;
        MqttSubscriptionOption option = new MqttSubscriptionOption(MqttQoS.EXACTLY_ONCE,
                true, true, MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS);
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("new/filter", option),
                new MqttTopicSubscription("old/filter", option));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, session.subscriptionCount(),
                Set.of("old/filter"), -121, 2, 42);

        assertEquals(List.of(2, 2), result.reasonCodes());
        assertEquals(2, result.granted().size());
        SubscribeProcessor.GrantedSubscription added = result.granted().get(0);
        assertFalse(added.existed());
        assertEquals(42, added.subscription().getSubscriptionIdentifier());
        assertTrue(added.subscription().isNoLocal());
        assertTrue(added.subscription().isRetainAsPublished());
        assertTrue(result.granted().get(1).existed());
    }

    private static MqttSubscribeMessage subscribeMessage(MqttProperties properties) {
        return new MqttSubscribeMessage(
                new MqttFixedHeader(MqttMessageType.SUBSCRIBE, false, MqttQoS.AT_LEAST_ONCE, false, 0),
                new MqttMessageIdAndPropertiesVariableHeader(1, properties),
                new MqttSubscribePayload(List.of(new MqttTopicSubscription("a/b", MqttQoS.AT_MOST_ONCE))));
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
    void rollbackRestoresPreviousSubscriptionWhenSessionAlive() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setStatus(SessionStatus.ONLINE);
        Subscription old = new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription attempted = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        session.putSubscription(old);
        Map<String, Subscription> previous = new HashMap<>();
        previous.put("a/b", session.putSubscription(attempted));
        TopicRegistry registry = new DefaultTopicRegistry();
        registry.registrySubscribeTopic("a/b", session, MqttQoS.EXACTLY_ONCE);

        SubscribeProcessor.rollbackSubscribe(session, registry,
                List.of(new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.EXACTLY_ONCE, session), attempted, true)), previous);

        assertSame(old, session.getSubscription("a/b"));
        assertEquals(1, registry.getSubscribesByTopic("a/b", MqttQoS.AT_MOST_ONCE).size());
    }

    @Test
    void rollbackRemovesEntriesWhenSessionDestroyed() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        Subscription old = new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription attempted = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        session.putSubscription(old);
        Map<String, Subscription> previous = new HashMap<>();
        previous.put("a/b", session.putSubscription(attempted));
        session.setStatus(SessionStatus.DESTROYED);
        TopicRegistry registry = new DefaultTopicRegistry();
        registry.registrySubscribeTopic("a/b", session, MqttQoS.EXACTLY_ONCE);

        SubscribeProcessor.rollbackSubscribe(session, registry,
                List.of(new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.EXACTLY_ONCE, session), attempted, true)), previous);

        assertNull(session.getSubscription("a/b"));
        assertTrue(registry.getSubscribesByTopic("a/b", MqttQoS.AT_MOST_ONCE).isEmpty());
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
