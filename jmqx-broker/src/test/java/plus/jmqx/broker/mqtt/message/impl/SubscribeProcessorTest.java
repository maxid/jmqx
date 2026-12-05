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
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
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
        assertTrue(added.newForQuota());
        assertEquals(42, added.subscription().getSubscriptionIdentifier());
        assertTrue(added.subscription().isNoLocal());
        assertTrue(added.subscription().isRetainAsPublished());
        assertEquals(MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS,
                added.subscription().getRetainHandling());
        assertFalse(result.granted().get(1).newForQuota());
    }

    @Test
    void quotaBoundaryGrantsExistingFilterAndDeniesNewFilter() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        AclManager aclManager = (s, t, a) -> true;
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("old/filter", MqttQoS.AT_MOST_ONCE),
                new MqttTopicSubscription("new/filter", MqttQoS.AT_MOST_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 1, 1, Set.of("old/filter"), -121, 2, null);

        assertEquals(List.of(0, -121), result.reasonCodes());
        assertEquals(1, result.granted().size());
        assertEquals("old/filter", result.granted().get(0).topic().getTopicFilter());
        assertFalse(result.granted().get(0).newForQuota());
    }

    @Test
    void duplicateFilterInOnePacketChargesQuotaOnce() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        AclManager aclManager = (s, t, a) -> true;
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("a/b", MqttQoS.AT_MOST_ONCE),
                new MqttTopicSubscription("a/b", MqttQoS.AT_LEAST_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 1, 0, Set.<String>of(), -121, 2, null);

        assertEquals(List.of(0, 1), result.reasonCodes());
        assertEquals(2, result.granted().size());
        assertTrue(result.granted().get(0).newForQuota());
        assertFalse(result.granted().get(1).newForQuota());
        assertEquals(MqttQoS.AT_MOST_ONCE, result.granted().get(0).subscription().getGrantedQos());
        assertEquals(MqttQoS.AT_LEAST_ONCE, result.granted().get(1).subscription().getGrantedQos());
    }

    @Test
    void v3SubscriptionIgnoresOptionBits() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_3_1_1.protocolLevel());
        AclManager aclManager = (s, t, a) -> true;
        MqttSubscriptionOption option = new MqttSubscriptionOption(MqttQoS.EXACTLY_ONCE,
                true, true, MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS);
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("v3/filter", option));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, 0, Set.<String>of(), -128, 2, null);

        assertEquals(List.of(2), result.reasonCodes());
        Subscription stored = result.granted().get(0).subscription();
        assertEquals(MqttQoS.EXACTLY_ONCE, stored.getGrantedQos());
        assertFalse(stored.isNoLocal());
        assertFalse(stored.isRetainAsPublished());
        assertEquals(MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE,
                stored.getRetainHandling());
    }

    @Test
    void parseSubscriptionIdentifierHandlesBoundaries() {
        MqttProperties maximum = new MqttProperties();
        maximum.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 268_435_455));
        SubscribeProcessor.ParsedIdentifier accepted = SubscribeProcessor.parseSubscriptionIdentifier(
                subscribeMessage(maximum), MqttVersion.MQTT_5.protocolLevel());
        assertTrue(accepted.valid());
        assertEquals(268_435_455, accepted.value());

        MqttProperties aboveMaximum = new MqttProperties();
        aboveMaximum.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 268_435_456));
        assertFalse(SubscribeProcessor.parseSubscriptionIdentifier(
                subscribeMessage(aboveMaximum), MqttVersion.MQTT_5.protocolLevel()).valid());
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
                        new SubscribeTopic("a/b", MqttQoS.EXACTLY_ONCE, session), attempted, false)), previous);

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
                        new SubscribeTopic("a/b", MqttQoS.EXACTLY_ONCE, session), attempted, false)), previous);

        assertNull(session.getSubscription("a/b"));
        assertTrue(registry.getSubscribesByTopic("a/b", MqttQoS.AT_MOST_ONCE).isEmpty());
    }

    @Test
    void duplicateFilterLastWriteWinsInIndexAndRegistry() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        TopicRegistry registry = new DefaultTopicRegistry();
        Subscription qos0 = new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription qos1 = new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);

        // 模拟 apply 阶段同一报文的重复 filter：先移除旧 registry 项，再写索引与最新项
        session.putSubscription(qos0);
        registry.registrySubscribeTopic("a/b", session, MqttQoS.AT_MOST_ONCE);
        registry.removeSubscribeTopic(new SubscribeTopic("a/b", MqttQoS.AT_MOST_ONCE, session));
        session.putSubscription(qos1);
        registry.registrySubscribeTopic("a/b", session, MqttQoS.AT_LEAST_ONCE);

        // 端到端 apply/fan-out 的重复 filter 广播次数由 Task 10 覆盖
        assertEquals(1, session.subscriptionCount());
        assertEquals(MqttQoS.AT_LEAST_ONCE, session.getSubscription("a/b").getGrantedQos());
        Set<SubscribeTopic> registered = registry.getSubscribesByTopic("a/b", MqttQoS.EXACTLY_ONCE);
        assertEquals(1, registered.size());
        assertEquals(MqttQoS.AT_LEAST_ONCE, registered.iterator().next().getQoS());
    }

    @Test
    void duplicateFilterRollbackRestoresPrePacketSubscription() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setStatus(SessionStatus.ONLINE);
        Subscription prePacket = new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription first = new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription second = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        session.putSubscription(prePacket);
        TopicRegistry registry = new DefaultTopicRegistry();
        registry.registrySubscribeTopic("a/b", session, MqttQoS.AT_MOST_ONCE);
        // 报文内两次替换后的最终状态
        session.putSubscription(first);
        registry.registrySubscribeTopic("a/b", session, MqttQoS.AT_LEAST_ONCE);
        registry.removeSubscribeTopic(new SubscribeTopic("a/b", MqttQoS.AT_LEAST_ONCE, session));
        session.putSubscription(second);
        registry.registrySubscribeTopic("a/b", session, MqttQoS.EXACTLY_ONCE);
        Map<String, Subscription> previous = new HashMap<>();
        previous.put("a/b", prePacket);

        SubscribeProcessor.rollbackSubscribe(session, registry, List.of(
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.AT_LEAST_ONCE, session), first, false),
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.EXACTLY_ONCE, session), second, false)), previous);

        assertSame(prePacket, session.getSubscription("a/b"));
        Set<SubscribeTopic> registered = registry.getSubscribesByTopic("a/b", MqttQoS.EXACTLY_ONCE);
        assertEquals(1, registered.size());
        assertEquals(MqttQoS.AT_MOST_ONCE, registered.iterator().next().getQoS());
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
