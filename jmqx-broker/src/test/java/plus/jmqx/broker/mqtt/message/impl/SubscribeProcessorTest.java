package plus.jmqx.broker.mqtt.message.impl;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageIdAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscribePayload;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REASON_STRING;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.USER_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscribeProcessorTest {

    @Test
    void grantedQosIsCappedByServerMaximum() {
        assertEquals(1, SubscribeProcessor.grantedQos(2, 1));
        assertEquals(0, SubscribeProcessor.grantedQos(1, 0));
        assertEquals(2, SubscribeProcessor.grantedQos(2, 2));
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

    @Test
    void aclDeniedSubAckCarriesDiagnostics() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        config.setReasonStrings(Map.of(0x87, "denied by policy"));
        config.setServerUserProperties(Map.of("server", "jmqx"));

        MqttSubAckMessage subAck = SubscribeProcessor.buildSubAckMessage(
                session, 7, List.of(0, -121), config);

        MqttMessageIdAndPropertiesVariableHeader header =
                (MqttMessageIdAndPropertiesVariableHeader) subAck.variableHeader();
        assertEquals("denied by policy", ((MqttProperties.StringProperty)
                header.properties().getProperty(REASON_STRING.value())).value());
        assertEquals("jmqx", ((MqttProperties.UserProperty) header.properties()
                .getProperties(USER_PROPERTY.value()).get(0)).value().value);
        assertEquals(List.of(0, 135), subAck.payload().reasonCodes());
    }

    @Test
    void subAckDiagnosticsSuppressedWhenProblemInformationDisabled() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.getMqttConnection().setRequestProblemInformation(false);
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        config.setServerUserProperties(Map.of("server", "jmqx"));

        MqttSubAckMessage subAck = SubscribeProcessor.buildSubAckMessage(
                session, 7, List.of(-121), config);

        // RPI=0 -> 无诊断，回退到无属性旧形态
        assertTrue(subAck.idAndPropertiesVariableHeader().properties().listAll().isEmpty());
        assertEquals(List.of(135), subAck.payload().reasonCodes());
    }

    @Test
    void successfulSubAckKeepsLegacyShape() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);

        MqttSubAckMessage subAck = SubscribeProcessor.buildSubAckMessage(
                session, 7, List.of(0, 1), config);

        assertTrue(subAck.idAndPropertiesVariableHeader().properties().listAll().isEmpty());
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

        // apply 阶段对同一报文的重复 filter 不再先移除旧 registry 项，而是直接覆盖写入，
        // 避免重订阅过程中出现 registry 可见空窗。
        session.putSubscription(qos0);
        registry.registrySubscribeTopic("a/b", session, MqttQoS.AT_MOST_ONCE);
        session.putSubscription(qos1);
        registry.registrySubscribeTopic("a/b", session, MqttQoS.AT_LEAST_ONCE);

        // 会话索引以最后一条授予结果为准。
        assertEquals(1, session.subscriptionCount());
        assertEquals(MqttQoS.AT_LEAST_ONCE, session.getSubscription("a/b").getGrantedQos());
        // registry 只保留一项：SubscribeTopic.equals 仅含 filter+session，Set.add 不替换已存在项，
        // 因此 registry 中的 QoS 可能仍是第一条的值。registry QoS 非权威，投递以会话索引为准
        // （见 SubscriptionDelivery.plan）；端到端重复 filter 的广播次数由网络用例覆盖。
        Set<SubscribeTopic> registered = registry.getSubscribesByTopic("a/b", MqttQoS.EXACTLY_ONCE);
        assertEquals(1, registered.size());
        assertEquals(MqttQoS.AT_MOST_ONCE, registered.iterator().next().getQoS());
    }

    @Test
    void rollbackDoesNotOverwriteNewerSubscription() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setStatus(SessionStatus.ONLINE);
        TopicRegistry registry = new DefaultTopicRegistry();
        Subscription applied = new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription newer = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, true, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE, 9);
        // 本次 apply 之后，订阅已被更新的 apply/接管连接改写。
        session.putSubscription(newer);
        registry.registrySubscribeTopic("a/b", session, MqttQoS.EXACTLY_ONCE);
        Map<String, Subscription> previous = new HashMap<>();
        previous.put("a/b", new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));

        SubscribeProcessor.rollbackSubscribe(session, registry,
                List.of(new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.AT_LEAST_ONCE, session), applied, false)), previous);

        // 旧 apply 的回滚必须放弃，不得覆盖更新的订阅与 registry 项。
        assertSame(newer, session.getSubscription("a/b"));
        Set<SubscribeTopic> registered = registry.getSubscribesByTopic("a/b", MqttQoS.EXACTLY_ONCE);
        assertEquals(1, registered.size());
        assertEquals(MqttQoS.EXACTLY_ONCE, registered.iterator().next().getQoS());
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

    @Test
    void invalidSharedFilterReturnsTopicFilterInvalid() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        AclManager aclManager = (s, t, a) -> true;
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("$share/g/", MqttQoS.AT_MOST_ONCE),
                new MqttTopicSubscription("ok/topic", MqttQoS.AT_MOST_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, 0, Set.of(), -121, 2, null);

        assertEquals(List.of(0x8F, 0), result.reasonCodes());
        assertEquals(1, result.granted().size());
        assertEquals("ok/topic", result.granted().get(0).topic().getTopicFilter());
    }

    @Test
    void invalidSharedFilterUsesV3DenyCode() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_3_1_1.protocolLevel());
        AclManager aclManager = (s, t, a) -> true;
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("$share/g/", MqttQoS.AT_MOST_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, 0, Set.of(), -128, 2, null);

        assertEquals(List.of(0x80), result.reasonCodes());
        assertTrue(result.granted().isEmpty());
    }

    @Test
    void sharedSubscriptionChecksAclAgainstBaseFilterAndKeepsParsed() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        List<String> checked = new ArrayList<>();
        AclManager aclManager = (s, t, a) -> {
            checked.add(t);
            return true;
        };
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("$share/g/sensor/+", MqttQoS.AT_MOST_ONCE),
                new MqttTopicSubscription("sensor/+", MqttQoS.AT_MOST_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, 0, Set.of(), -121, 2, null);

        assertEquals(List.of("sensor/+", "sensor/+"), checked);
        assertEquals(2, result.granted().size());
        assertEquals("g", result.granted().get(0).shared().shareName());
        assertEquals("sensor/+", result.granted().get(0).shared().baseFilter());
        assertNull(result.granted().get(1).shared());
    }

    @Test
    void detectsNoLocalOnSharedSubscriptionOnly() {
        MqttSubscriptionOption noLocal = new MqttSubscriptionOption(
                MqttQoS.AT_LEAST_ONCE, true, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE);
        assertTrue(SubscribeProcessor.hasSharedNoLocal(List.of(
                new MqttTopicSubscription("$share/g/t", noLocal))));
        assertFalse(SubscribeProcessor.hasSharedNoLocal(List.of(
                new MqttTopicSubscription("t", noLocal))));
        assertFalse(SubscribeProcessor.hasSharedNoLocal(List.of(
                new MqttTopicSubscription("$share/g/t", MqttSubscriptionOption.onlyFromQos(
                        MqttQoS.AT_LEAST_ONCE)))));
    }

    @Test
    void invalidSharedFilterWithNoLocalDisconnectsBeforeSubAck() {
        RecordingConnection connection = new RecordingConnection();
        MqttSession session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        MqttSubscriptionOption noLocal = new MqttSubscriptionOption(
                MqttQoS.AT_LEAST_ONCE, true, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE);
        MqttSubscribeMessage message = MqttMessageBuilder.subMessage(1, List.of(
                new MqttTopicSubscription("$share/g/#/b", noLocal)));
        MessageWrapper<MqttSubscribeMessage> wrapper =
                new MessageWrapper<>(message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);

        new SubscribeProcessor().process(wrapper, session, contextView());

        assertEquals((byte) 0x82, connection.disconnectReason);
        assertTrue(session.subscriptionFilters().isEmpty());
        assertEquals(0, session.subscriptionCount());
    }

    @Test
    void sharedSubscriptionRollbackRestoresRegistryMember() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setStatus(SessionStatus.ONLINE);
        TopicRegistry registry = new DefaultTopicRegistry();
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "a/b");
        Subscription old = new Subscription("$share/g/a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription attempted = new Subscription("$share/g/a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        session.putSubscription(old);
        shared.register(key, session);
        Map<String, Subscription> previous = new HashMap<>();
        previous.put("$share/g/a/b", session.putSubscription(attempted));
        shared.unregister(key, session);
        shared.register(key, session);

        SubscribeProcessor.rollbackSubscribe(session, registry, shared,
                List.of(new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("$share/g/a/b", MqttQoS.AT_LEAST_ONCE, session),
                        attempted, false,
                        new SharedTopicFilter.Parsed("g", "a/b"))), previous);

        assertSame(old, session.getSubscription("$share/g/a/b"));
        assertTrue(shared.hasMembers(key));
        assertSame(old, shared.select(key).subscription());
    }

    @Test
    void sharedRollbackRejectedWithoutSharedRegistry() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        TopicRegistry registry = new DefaultTopicRegistry();
        Subscription subscription = new Subscription("$share/g/a/b", MqttQoS.AT_MOST_ONCE,
                false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        SubscribeProcessor.GrantedSubscription entry =
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("$share/g/a/b", MqttQoS.AT_MOST_ONCE, session),
                        subscription, false, new SharedTopicFilter.Parsed("g", "a/b"));

        assertThrows(IllegalArgumentException.class, () ->
                SubscribeProcessor.rollbackSubscribe(
                        session, registry, List.of(entry), Map.of()));
    }

    private static ContextView contextView() {
        ReceiveContext<?> context = (ReceiveContext<?>) java.lang.reflect.Proxy.newProxyInstance(
                SubscribeProcessorTest.class.getClassLoader(),
                new Class<?>[]{ReceiveContext.class},
                (proxy, method, args) -> method.getReturnType() == boolean.class ? false : null);
        return Context.of(ReceiveContext.class, context);
    }

    private static final class RecordingConnection extends MqttConnection {

        private final MqttSession session = new MqttSession();
        private byte disconnectReason;

        private RecordingConnection() {
            super(null, null);
            session.setMqttConnection(this);
        }

        @Override
        public MqttSession currentSession() {
            return session;
        }

        @Override
        public void closeWithDisconnect(byte reasonCode, MqttProperties properties) {
            disconnectReason = reasonCode;
        }
    }
}
