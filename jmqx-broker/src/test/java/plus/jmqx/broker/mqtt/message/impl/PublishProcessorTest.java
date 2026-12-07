package plus.jmqx.broker.mqtt.message.impl;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import plus.jmqx.broker.acl.AclAction;
import plus.jmqx.broker.acl.AclExecutor;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthExecutor;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthRegistry;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterNode;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.cluster.ClusterSession;
import plus.jmqx.broker.cluster.ClusterStatus;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ContextHolder;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.HeapMqttMessage;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.SharedGroup;
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectMessage;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage;
import plus.jmqx.broker.mqtt.message.dispatch.DisconnectMessage;
import plus.jmqx.broker.mqtt.message.dispatch.PlatformDispatcher;
import plus.jmqx.broker.mqtt.message.dispatch.PublishMessage;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.SessionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.Event;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.netty.Connection;
import reactor.netty.NettyOutbound;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PublishProcessorTest {

    @Test
    void detectsClientInjectedSubscriptionIdentifier() {
        MqttPublishMessage plain = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_MOST_ONCE,
                1, "t/plain", Unpooled.wrappedBuffer(new byte[]{1}));
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 1));
        MqttPublishMessage withIdentifier = MqttMessageBuilder.publishMessage(false,
                MqttQoS.AT_MOST_ONCE, false, 2, "t/id", Unpooled.wrappedBuffer(new byte[]{2}), properties);
        try {
            assertFalse(PublishProcessor.hasSubscriptionIdentifier(plain));
            assertTrue(PublishProcessor.hasSubscriptionIdentifier(withIdentifier));
        } finally {
            MessageUtils.safeRelease(plain);
            MessageUtils.safeRelease(withIdentifier);
        }
    }

    @Test
    void detectsInvalidResponseTopics() {
        MqttProperties valid = new MqttProperties();
        valid.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/t"));
        MqttProperties wildcard = new MqttProperties();
        wildcard.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/+"));
        MqttProperties multiWildcard = new MqttProperties();
        multiWildcard.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/#"));
        MqttProperties empty = new MqttProperties();
        empty.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), ""));

        MqttPublishMessage validMessage = message(valid);
        MqttPublishMessage wildcardMessage = message(wildcard);
        MqttPublishMessage multiWildcardMessage = message(multiWildcard);
        MqttPublishMessage emptyMessage = message(empty);
        MqttPublishMessage noResponseTopic = message(new MqttProperties());
        MqttPublishMessage noProperties = MqttMessageBuilder.publishMessage(false,
                MqttQoS.AT_LEAST_ONCE, 1, "p/t", Unpooled.wrappedBuffer(new byte[]{1}));
        try {
            assertFalse(PublishProcessor.hasInvalidResponseTopic(validMessage));
            assertTrue(PublishProcessor.hasInvalidResponseTopic(wildcardMessage));
            assertTrue(PublishProcessor.hasInvalidResponseTopic(multiWildcardMessage));
            assertTrue(PublishProcessor.hasInvalidResponseTopic(emptyMessage));
            assertFalse(PublishProcessor.hasInvalidResponseTopic(noResponseTopic));
            assertFalse(PublishProcessor.hasInvalidResponseTopic(noProperties));
        } finally {
            MessageUtils.safeRelease(validMessage);
            MessageUtils.safeRelease(wildcardMessage);
            MessageUtils.safeRelease(multiWildcardMessage);
            MessageUtils.safeRelease(emptyMessage);
            MessageUtils.safeRelease(noResponseTopic);
            MessageUtils.safeRelease(noProperties);
        }
    }

    private static MqttPublishMessage message(MqttProperties properties) {
        return MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE, false, 1,
                "p/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
    }

    @Test
    void noMatchingSubscribersUsesNoMatchingSubscribersReasonCode() {
        assertEquals(MqttReasonCodes.PubAck.NO_MATCHING_SUBSCRIBERS.byteValue(),
                PublishProcessor.publishSuccessReasonCode(0));
        assertEquals(MqttReasonCodes.PubAck.SUCCESS.byteValue(),
                PublishProcessor.publishSuccessReasonCode(2));
    }

    @Test
    void qos2DuplicateIsDetectedBeforeCachingAgain() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());

        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                7, "t/1", Unpooled.wrappedBuffer(new byte[]{1}));
        try {
            assertFalse(PublishProcessor.isQos2Duplicate(session, MqttQoS.EXACTLY_ONCE, 7));
            session.cacheQos2Msg(7, MessageUtils.wrapPublishMessage(message, MqttQoS.EXACTLY_ONCE, 0));
            assertTrue(PublishProcessor.isQos2Duplicate(session, MqttQoS.EXACTLY_ONCE, 7));
            assertFalse(PublishProcessor.isQos2Duplicate(session, MqttQoS.AT_LEAST_ONCE, 7));
        } finally {
            MessageUtils.safeRelease(message);
            MessageUtils.safeRelease(session.removeQos2Msg(7));
        }
    }

    @Test
    void releaseInboundIfNotCachedReleasesOnlyUncachedMessages() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        connection.configureFlowControl(
                new ServerCapabilities(0, 1, 2, 16, null, true, false), 0, 0, 0);

        assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(7));
        PublishProcessor.releaseInboundIfNotCached(session, connection, MqttQoS.AT_LEAST_ONCE, 7);
        assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(7));

        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                7, "t/2", Unpooled.wrappedBuffer(new byte[]{2}));
        try {
            session.cacheQos2Msg(7, MessageUtils.wrapPublishMessage(source, MqttQoS.EXACTLY_ONCE, 0));
            PublishProcessor.releaseInboundIfNotCached(session, connection, MqttQoS.EXACTLY_ONCE, 7);
            // 缓存存在时配额仍被占用
            assertEquals(MqttConnection.InboundQuota.EXCEEDED, connection.tryAcquireInbound(8));
        } finally {
            MessageUtils.safeRelease(source);
            MessageUtils.safeRelease(session.removeQos2Msg(7));
        }
    }

    @Test
    void nullVariableHeaderIsNotInvalidResponseTopic() {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(
                MqttMessageType.PUBLISH, false, MqttQoS.AT_LEAST_ONCE, false, 0);
        MqttPublishMessage message = new MqttPublishMessage(
                fixedHeader, null, Unpooled.EMPTY_BUFFER);
        try {
            assertFalse(PublishProcessor.hasInvalidResponseTopic(message));
        } finally {
            MessageUtils.safeRelease(message);
        }
        // MqttPublishVariableHeader 为 final 且构造器把 null 归一化为 NO_PROPERTIES，
        // properties() == null 分支不可达；生产代码保留该防御以与 hasSubscriptionIdentifier 一致。
    }

    @Test
    void rejectsQos0InvalidResponseTopicWithProtocolErrorDisconnect() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_MOST_ONCE, "bad/+");
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        config.setServerUserProperties(Map.of("server", "jmqx"));
        try {
            assertTrue(PublishProcessor.rejectInvalidResponseTopic(connection,
                    connection.currentSession(), message, config));
            List<MqttMessage> outbound = outbound(channel);
            assertEquals(1, outbound.size());
            assertEquals(MqttMessageType.DISCONNECT, outbound.get(0).fixedHeader().messageType());
            MqttReasonCodeAndPropertiesVariableHeader header =
                    (MqttReasonCodeAndPropertiesVariableHeader) outbound.get(0).variableHeader();
            assertEquals(MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            assertNotNull(header.properties()
                    .getProperty(MqttProperties.MqttPropertyType.REASON_STRING.value()));
            assertEquals("server", ((MqttProperties.UserProperty) header.properties()
                    .getProperties(MqttProperties.MqttPropertyType.USER_PROPERTY.value())
                    .get(0)).value().key);
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void qos0InvalidResponseTopicDisconnectIgnoresProblemInformation() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        connection.setRequestProblemInformation(false);
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_MOST_ONCE, "bad/+");
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        try {
            assertTrue(PublishProcessor.rejectInvalidResponseTopic(connection,
                    connection.currentSession(), message, config));
            MqttReasonCodeAndPropertiesVariableHeader header =
                    (MqttReasonCodeAndPropertiesVariableHeader) outbound(channel).get(0).variableHeader();
            // 主动 DISCONNECT 使用 buildAlways，RPI=0 也不得抑制诊断
            assertNotNull(header.properties()
                    .getProperty(MqttProperties.MqttPropertyType.REASON_STRING.value()));
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void rejectsQos1InvalidResponseTopicWithTopicNameInvalidPubAck() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_LEAST_ONCE, "bad/#");
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        try {
            assertTrue(PublishProcessor.rejectInvalidResponseTopic(connection,
                    connection.currentSession(), message, config));
            List<MqttMessage> outbound = outbound(channel);
            assertEquals(1, outbound.size());
            assertEquals(MqttMessageType.PUBACK, outbound.get(0).fixedHeader().messageType());
            MqttPubReplyMessageVariableHeader header =
                    (MqttPubReplyMessageVariableHeader) outbound.get(0).variableHeader();
            assertEquals(MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            assertNotNull(header.properties()
                    .getProperty(MqttProperties.MqttPropertyType.REASON_STRING.value()));
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void rejectsQos2InvalidResponseTopicWithTopicNameInvalidPubRec() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        MqttPublishMessage message = responseTopicMessage(MqttQoS.EXACTLY_ONCE, "bad/+");
        try {
            assertTrue(PublishProcessor.rejectInvalidResponseTopic(connection,
                    connection.currentSession(), message, new MqttConfiguration()));
            List<MqttMessage> outbound = outbound(channel);
            assertEquals(1, outbound.size());
            assertEquals(MqttMessageType.PUBREC, outbound.get(0).fixedHeader().messageType());
            MqttPubReplyMessageVariableHeader header =
                    (MqttPubReplyMessageVariableHeader) outbound.get(0).variableHeader();
            assertEquals(MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void suppressesReasonStringWhenRequestProblemInformationDisabled() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        connection.setRequestProblemInformation(false);
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_LEAST_ONCE, "bad/+");
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        try {
            assertTrue(PublishProcessor.rejectInvalidResponseTopic(connection,
                    connection.currentSession(), message, config));
            List<MqttMessage> outbound = outbound(channel);
            assertEquals(1, outbound.size());
            MqttPubReplyMessageVariableHeader header =
                    (MqttPubReplyMessageVariableHeader) outbound.get(0).variableHeader();
            assertEquals(MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            assertNull(header.properties()
                    .getProperty(MqttProperties.MqttPropertyType.REASON_STRING.value()));
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void ignoresInvalidResponseTopicForV3Session() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel, MqttVersion.MQTT_3_1_1.protocolLevel());
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_LEAST_ONCE, "bad/+");
        try {
            assertFalse(PublishProcessor.rejectInvalidResponseTopic(connection,
                    connection.currentSession(), message, new MqttConfiguration()));
            assertTrue(outbound(channel).isEmpty());
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void acceptsValidResponseTopic() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_LEAST_ONCE, "reply/t");
        try {
            assertFalse(PublishProcessor.rejectInvalidResponseTopic(connection,
                    connection.currentSession(), message, new MqttConfiguration()));
            assertTrue(outbound(channel).isEmpty());
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void rejectionDoesNotReleaseAnotherInflightQuota() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        connection.configureFlowControl(
                new ServerCapabilities(0, 1, 2, 16, null, true, false), 0, 0, 0);
        assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(7));
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_LEAST_ONCE, "bad/+");
        try {
            assertTrue(PublishProcessor.rejectInvalidResponseTopic(connection,
                    connection.currentSession(), message, new MqttConfiguration()));
            // 拒绝发生在 acquire 之前，不能误删同 packetId 的他人配额
            assertEquals(MqttConnection.InboundQuota.EXCEEDED, connection.tryAcquireInbound(8));
        } finally {
            connection.releaseInbound(7);
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void processRejectsInvalidResponseTopicBeforeAclAndQuota() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_LEAST_ONCE, "bad/+");
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        ReceiveContext<MqttConfiguration> context = new RejectingContext(config);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        ContextView view = Context.of(ReceiveContext.class, context);
        try {
            new PublishProcessor().process(wrapper, connection.currentSession(), view);
            List<MqttMessage> outbound = outbound(channel);
            assertEquals(1, outbound.size());
            assertEquals(MqttMessageType.PUBACK, outbound.get(0).fixedHeader().messageType());
            MqttPubReplyMessageVariableHeader header =
                    (MqttPubReplyMessageVariableHeader) outbound.get(0).variableHeader();
            assertEquals(MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            // 拒绝先于 ACL 与 tryAcquireInbound：packetId 7 未被登记，应可再次获取
            assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(7));
        } finally {
            connection.releaseInbound(7);
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void invalidResponseTopicDoesNotSpreadToCluster() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        MqttPublishMessage message = responseTopicMessage(MqttQoS.AT_LEAST_ONCE, "bad/+");
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));
            assertTrue(context.clusterRegistry().spread.isEmpty());
            MqttPubReplyMessageVariableHeader header = pubReply(outbound(channel), MqttMessageType.PUBACK);
            assertEquals(MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void aclRejectionDoesNotSpreadToCluster() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(false);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 7, "t/deny", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));
            assertTrue(context.clusterRegistry().spread.isEmpty());
            MqttPubReplyMessageVariableHeader header = pubReply(outbound(channel), MqttMessageType.PUBACK);
            assertEquals(MqttReasonCodes.PubAck.NOT_AUTHORIZED.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void validPublishSpreadsExactlyOnceWithOriginalProperties() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "text/plain"));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false,
                MqttQoS.AT_LEAST_ONCE, false, 7, "t/ok",
                Unpooled.wrappedBuffer(new byte[]{1, 2}), properties);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));
            assertEquals(1, context.clusterRegistry().spread.size());
            ClusterMessage clusterMessage = context.clusterRegistry().spread.get(0);
            assertEquals(ClusterMessage.ClusterEvent.PUBLISH, clusterMessage.getClusterEvent());
            HeapMqttMessage heap = (HeapMqttMessage) clusterMessage.getMessage();
            assertEquals("t/ok", heap.getTopic());
            assertEquals("text/plain", heap.getProperties().getContentType());
            assertEquals(1, heap.getProperties().getUserProperties().size());
            assertTrue(heap.getProperties().getSubscriptionIdentifiers().isEmpty());
        } finally {
            MessageUtils.safeRelease(message);
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void directedPublishSpreadsAsTargetEvent() {
        TestContext context = new TestContext(true);
        MqttConnection connection = MqttConnection.init(null, null);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 7, "t/target", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setClientId("target-device");
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));
            assertEquals(1, context.clusterRegistry().spread.size());
            ClusterMessage clusterMessage = context.clusterRegistry().spread.get(0);
            assertEquals(ClusterMessage.ClusterEvent.PUBLISH_TARGET, clusterMessage.getClusterEvent());
            HeapMqttMessage heap = (HeapMqttMessage) clusterMessage.getMessage();
            assertEquals("target-device", heap.getClientId());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void qos2QuotaRejectionSkipsRetainPublishCallbackAndSpread() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        MqttSession session = connection.currentSession();
        session.setMaxInflightQos2(1);
        MqttPublishMessage cached = publish(MqttQoS.EXACTLY_ONCE, 9, "t/q2drop", false);
        session.cacheQos2Msg(9, MessageUtils.wrapPublishMessage(cached, MqttQoS.EXACTLY_ONCE, 0));
        MqttPublishMessage message = publish(MqttQoS.EXACTLY_ONCE, 7, "t/q2drop", true);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));
            assertTrue(context.clusterRegistry().spread.isEmpty());
            assertTrue(context.messageRegistry().getRetainMessage("t/q2drop").isEmpty());
            assertEquals(0, context.publishedCount());
            MqttPubReplyMessageVariableHeader header = pubReply(outbound(channel), MqttMessageType.PUBREC);
            assertEquals(MqttReasonCodes.PubRec.QUOTA_EXCEEDED.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            assertFalse(session.existQos2Msg(7));
        } finally {
            MessageUtils.safeRelease(message);
            MessageUtils.safeRelease(cached);
            MessageUtils.safeRelease(session.removeQos2Msg(9));
            connection.releaseInbound(7);
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void qos2SuccessRetainsPublishesAndSpreads() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        MqttSession session = connection.currentSession();
        // 有匹配订阅时 PUBREC 成功原因码为 0x00（无订阅为 0x10）
        context.topicRegistry().registrySubscribeTopic(
                new SubscribeTopic("t/q2ok", MqttQoS.AT_LEAST_ONCE, session));
        MqttPublishMessage message = publish(MqttQoS.EXACTLY_ONCE, 7, "t/q2ok", true);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));
            assertEquals(1, context.clusterRegistry().spread.size());
            assertEquals(ClusterMessage.ClusterEvent.PUBLISH,
                    context.clusterRegistry().spread.get(0).getClusterEvent());
            assertEquals(1, context.messageRegistry().getRetainMessage("t/q2ok").size());
            assertEquals(1, context.publishedCount());
            MqttPubReplyMessageVariableHeader header = pubReply(outbound(channel), MqttMessageType.PUBREC);
            assertEquals(MqttReasonCodes.PubRec.SUCCESS.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            assertTrue(session.existQos2Msg(7));
        } finally {
            MessageUtils.safeRelease(message);
            MessageUtils.safeRelease(session.removeQos2Msg(7));
            connection.releaseInbound(7);
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void serverApiBroadcastSpreadsWithClusterSession() {
        TestContext context = new TestContext(true);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 0, "t/api", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));
            assertEquals(1, context.clusterRegistry().spread.size());
            ClusterMessage clusterMessage = context.clusterRegistry().spread.get(0);
            assertEquals(ClusterMessage.ClusterEvent.PUBLISH, clusterMessage.getClusterEvent());
            assertEquals("t/api", ((HeapMqttMessage) clusterMessage.getMessage()).getTopic());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void serverApiTargetedPublishSpreadsWithTargetId() {
        TestContext context = new TestContext(true);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 0, "t/api/target", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setClientId("target");
        try {
            context.processor().process(wrapper, ClusterSession.wrapClientId("target"), view(context));
            assertEquals(1, context.clusterRegistry().spread.size());
            ClusterMessage clusterMessage = context.clusterRegistry().spread.get(0);
            assertEquals(ClusterMessage.ClusterEvent.PUBLISH_TARGET, clusterMessage.getClusterEvent());
            assertEquals("target", ((HeapMqttMessage) clusterMessage.getMessage()).getClientId());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void clusterOriginatedBroadcastDoesNotSpreadAgain() {
        TestContext context = new TestContext(true);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 0, "t/cluster", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), true);
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));
            assertTrue(context.clusterRegistry().spread.isEmpty());
            assertEquals(0, context.publishedCount());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void clusterOriginatedTargetedMessageDoesNotSpreadAgain() {
        TestContext context = new TestContext(true);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 0, "t/cluster/target", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), true);
        wrapper.setClientId("target");
        try {
            context.processor().process(wrapper, ClusterSession.wrapClientId("target"), view(context));
            assertTrue(context.clusterRegistry().spread.isEmpty());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void disabledClusterDoesNotSpreadServerApiPublish() {
        TestContext context = new TestContext(true, false);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 0, "t/api", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));
            assertTrue(context.clusterRegistry().spread.isEmpty());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void eventTopicsDoNotTriggerPublishCallback() {
        TestContext context = new TestContext(true);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0, Event.CONNECT.topicName(), false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));
            assertEquals(0, context.publishedCount());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void sharedOnlyMatchYieldsSuccessPubAck() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-1", "$share/g/t/shared");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/shared"), shared);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 7, "t/shared", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));

            MqttPubReplyMessageVariableHeader header = pubReply(
                    outbound(channel), MqttMessageType.PUBACK);
            assertEquals(MqttReasonCodes.PubAck.SUCCESS.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            assertEquals(1, shared.written().size());
        } finally {
            MessageUtils.safeRelease(message);
            shared.releaseWritten();
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void sharedTargetMessageDeliversOnlyToSharedMember() {
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-2", "$share/g/t/target");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/target"), shared);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0, "t/target", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), true);
        wrapper.setSharedGroup(new SharedGroup("g", "t/target"));
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));

            assertEquals(1, shared.written().size());
            assertTrue(context.clusterRegistry().spread.isEmpty());
            assertEquals(0, context.publishedCount());
        } finally {
            MessageUtils.safeRelease(message);
            shared.releaseWritten();
            context.close();
        }
    }

    @Test
    void directedPublishDoesNotFanOutToSharedMembers() {
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-3", "$share/g/t/directed");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/directed"), shared);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0, "t/directed", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setClientId("target-device");
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));
            assertTrue(shared.written().isEmpty());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void clusterOriginatedNormalPublishDoesNotDispatchShared() {
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-4", "$share/g/t/cluster");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/cluster"), shared);
        CapturingSession normal = sharedSession("normal-4", "t/cluster");
        context.topicRegistry().registrySubscribeTopic("t/cluster", normal, MqttQoS.AT_MOST_ONCE);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0, "t/cluster", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), true);
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));
            assertTrue(shared.written().isEmpty());
            assertEquals(1, normal.written().size());
            assertEquals(0, context.publishedCount());
        } finally {
            MessageUtils.safeRelease(message);
            shared.releaseWritten();
            normal.releaseWritten();
            context.close();
        }
    }

    @Test
    void normalClientQos0PublishDispatchesToSharedMember() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-q0", "$share/g/t/q0");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/q0"), shared);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0, "t/q0", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));

            assertEquals(1, shared.written().size());
            MqttPublishMessage delivered = (MqttPublishMessage) shared.written().get(0);
            assertEquals("t/q0", delivered.variableHeader().topicName());
        } finally {
            MessageUtils.safeRelease(message);
            shared.releaseWritten();
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void qos2SharedOnlyMatchYieldsSuccessPubRecWithoutImmediateDelivery() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-q2", "$share/g/t/q2shared");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/q2shared"), shared);
        MqttSession session = connection.currentSession();
        MqttPublishMessage message = publish(MqttQoS.EXACTLY_ONCE, 7, "t/q2shared", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, session, view(context));

            MqttPubReplyMessageVariableHeader header = pubReply(
                    outbound(channel), MqttMessageType.PUBREC);
            assertEquals(MqttReasonCodes.PubRec.SUCCESS.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            assertTrue(shared.written().isEmpty());
        } finally {
            MessageUtils.safeRelease(message);
            MessageUtils.safeRelease(session.removeQos2Msg(7));
            connection.releaseInbound(7);
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void twoSharedGroupsEachReceiveOneCopyOnQos1() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        CapturingSession g1 = sharedSession("shared-g1", "$share/g1/t/two");
        CapturingSession g2 = sharedSession("shared-g2", "$share/g2/t/two");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g1", "t/two"), g1);
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g2", "t/two"), g2);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 7, "t/two", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));

            assertEquals(1, g1.written().size());
            assertEquals(1, g2.written().size());
            MqttPubReplyMessageVariableHeader header = pubReply(
                    outbound(channel), MqttMessageType.PUBACK);
            assertEquals(MqttReasonCodes.PubAck.SUCCESS.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
        } finally {
            MessageUtils.safeRelease(message);
            g1.releaseWritten();
            g2.releaseWritten();
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    private static CapturingSession sharedSession(String clientId, String fullFilter) {
        CapturingSession session = new CapturingSession();
        session.setClientId(clientId);
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        session.setAtomicInteger(new AtomicInteger(0));
        session.setReplyMqttMessageMap(new ConcurrentHashMap<>());
        session.setQos2MsgCache(new ConcurrentHashMap<>());
        session.putSubscription(new plus.jmqx.broker.mqtt.topic.Subscription(
                fullFilter, MqttQoS.AT_LEAST_ONCE, false, false,
                io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
                        .SEND_AT_SUBSCRIBE, null));
        return session;
    }

    private static final class CapturingSession extends MqttSession {
        private final List<MqttMessage> written = new ArrayList<>();

        @Override
        public boolean write(MqttMessage mqttMessage, boolean retry) {
            written.add(mqttMessage);
            return true;
        }

        private List<MqttMessage> written() {
            return written;
        }

        private void releaseWritten() {
            for (MqttMessage message : written) {
                MessageUtils.safeRelease(message);
            }
            written.clear();
        }
    }

    private static MqttPublishMessage publish(MqttQoS qos, int packetId, String topic, boolean retain) {
        return MqttMessageBuilder.publishMessage(false, qos, retain, packetId, topic,
                Unpooled.wrappedBuffer(new byte[]{1, 2, 3}), new MqttProperties());
    }

    private static MqttPubReplyMessageVariableHeader pubReply(List<MqttMessage> outbound,
                                                              MqttMessageType type) {
        return outbound.stream()
                .filter(message -> message.fixedHeader().messageType() == type)
                .map(message -> (MqttPubReplyMessageVariableHeader) message.variableHeader())
                .findFirst()
                .orElseThrow(() -> new AssertionError("missing " + type));
    }

    private static ContextView view(ReceiveContext<MqttConfiguration> context) {
        return Context.of(ReceiveContext.class, context);
    }

    private static MqttConnection v5Connection(EmbeddedChannel channel) {
        return connection(channel, MqttVersion.MQTT_5.protocolLevel());
    }

    private static MqttConnection connection(EmbeddedChannel channel, byte protocolLevel) {
        MqttConnection connection = MqttConnection.init(writeThrough(channel), null);
        connection.currentSession().setProtocolVersion(protocolLevel);
        return connection;
    }

    private static MqttPublishMessage responseTopicMessage(MqttQoS qos, String responseTopic) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), responseTopic));
        return MqttMessageBuilder.publishMessage(false, qos, false, 7,
                "p/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
    }

    private static List<MqttMessage> outbound(EmbeddedChannel channel) {
        List<MqttMessage> messages = new ArrayList<>();
        for (Object message : channel.outboundMessages()) {
            messages.add((MqttMessage) message);
        }
        return messages;
    }

    /**
     * 构造可写穿到 {@link EmbeddedChannel} 的连接，用于观察实际出站报文。
     *
     * @param channel 嵌入通道
     * @return 可写连接
     */
    private static Connection writeThrough(EmbeddedChannel channel) {
        return new Connection() {
            @Override
            public Channel channel() {
                return channel;
            }

            @Override
            public NettyOutbound outbound() {
                return new NettyOutbound() {
                    @Override
                    public ByteBufAllocator alloc() {
                        return channel.alloc();
                    }

                    @Override
                    public NettyOutbound send(Publisher<? extends ByteBuf> dataStream,
                                              Predicate<ByteBuf> predicate) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public NettyOutbound sendObject(Publisher<?> dataStream,
                                                    Predicate<Object> predicate) {
                        Mono.from(dataStream).subscribe(channel::writeAndFlush);
                        return this;
                    }

                    @Override
                    public NettyOutbound sendObject(Object message) {
                        channel.writeAndFlush(message);
                        return this;
                    }

                    @Override
                    public <S> NettyOutbound sendUsing(Callable<? extends S> sourceInput,
                                                       BiFunction<? super Connection, ? super S, ?> mappedInput,
                                                       Consumer<? super S> sourceCleanup) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public NettyOutbound withConnection(Consumer<? super Connection> withConnection) {
                        withConnection.accept(writeThrough(channel));
                        return this;
                    }
                };
            }
        };
    }

    /**
     * 最小接收上下文替身：ACL 一旦被访问即失败。
     */
    private static final class RejectingContext implements ReceiveContext<MqttConfiguration> {

        private final MqttConfiguration config;
        private final SharedSubscriptionRegistry sharedSubscriptionRegistry =
                new DefaultSharedSubscriptionRegistry();
        private final SharedSubscriptionDispatcher sharedSubscriptionDispatcher =
                new SharedSubscriptionDispatcher(null, null, sharedSubscriptionRegistry);

        private RejectingContext(MqttConfiguration config) {
            this.config = config;
        }

        @Override
        public MqttConfiguration getConfiguration() {
            return config;
        }

        @Override
        public plus.jmqx.broker.mqtt.retry.TimeAckManager getTimeAckManager() {
            return null;
        }

        @Override
        public plus.jmqx.broker.cluster.ClusterRegistry getClusterRegistry() {
            return null;
        }

        @Override
        public plus.jmqx.broker.mqtt.registry.EventRegistry getEventRegistry() {
            return null;
        }

        @Override
        public plus.jmqx.broker.mqtt.registry.SessionRegistry getSessionRegistry() {
            return null;
        }

        @Override
        public plus.jmqx.broker.mqtt.registry.TopicRegistry getTopicRegistry() {
            return null;
        }

        @Override
        public SharedSubscriptionRegistry getSharedSubscriptionRegistry() {
            return sharedSubscriptionRegistry;
        }

        @Override
        public SharedSubscriptionDispatcher getSharedSubscriptionDispatcher() {
            return sharedSubscriptionDispatcher;
        }

        @Override
        public plus.jmqx.broker.mqtt.registry.MessageRegistry getMessageRegistry() {
            return null;
        }

        @Override
        public plus.jmqx.broker.mqtt.message.MessageDispatcher getMessageDispatcher() {
            return null;
        }

        @Override
        public plus.jmqx.broker.acl.AclManager getAclManager() {
            return null;
        }

        @Override
        public plus.jmqx.broker.acl.AclExecutor getAclExecutor() {
            throw new AssertionError("ACL should not be reached");
        }

        @Override
        public plus.jmqx.broker.auth.AuthManager getAuthManager() {
            return null;
        }

        @Override
        public plus.jmqx.broker.auth.AuthExecutor getAuthExecutor() {
            return null;
        }

        @Override
        public EnhancedAuthRegistry getEnhancedAuthRegistry() {
            return null;
        }

        @Override
        public EnhancedAuthExecutor getEnhancedAuthExecutor() {
            return null;
        }

        @Override
        public void dispatch(Consumer<plus.jmqx.broker.mqtt.message.dispatch.PlatformDispatcher> consumer) {
        }

        @Override
        public void accept(MqttSession session, MessageWrapper<MqttMessage> wrapper) {
        }
    }

    /**
     * 可配置的接收上下文：真实注册中心 + 假集群注册中心 + 可切换 ACL 结果，
     * 调度器使用 immediate 以便同步断言扩散与回调副作用。
     */
    private static final class TestContext implements ReceiveContext<MqttConfiguration> {

        private final MqttConfiguration  config;
        private final FakeClusterRegistry clusterRegistry = new FakeClusterRegistry();
        private final TopicRegistry      topicRegistry   = new DefaultTopicRegistry();
        private final MessageRegistry    messageRegistry = new DefaultMessageRegistry();
        private final FakeSessionRegistry sessionRegistry = new FakeSessionRegistry();
        private final AclExecutor        aclExecutor;
        private final SharedSubscriptionRegistry sharedSubscriptionRegistry =
                new DefaultSharedSubscriptionRegistry();
        private final SharedSubscriptionDispatcher sharedSubscriptionDispatcher;
        private final String             namespace;
        private final String             node;
        private       int                publishedCount;

        private TestContext(boolean aclAllowed) {
            this(aclAllowed, true);
        }

        private TestContext(boolean aclAllowed, boolean clusterEnabled) {
            this.namespace = "test-ns-" + UUID.randomUUID();
            this.node = "test-node-" + UUID.randomUUID();
            this.config = new MqttConfiguration();
            config.getClusterConfig().setEnabled(clusterEnabled);
            config.getClusterConfig().setNamespace(namespace);
            config.getClusterConfig().setNode(node);
            this.aclExecutor = new AclExecutor(new AclManager() {
                @Override
                public boolean check(MqttSession session, String topic, AclAction action) {
                    return aclAllowed;
                }

                @Override
                public boolean requiresOffload() {
                    return false;
                }
            }, config);
            this.sharedSubscriptionDispatcher = new SharedSubscriptionDispatcher(
                    config, clusterRegistry, sharedSubscriptionRegistry);
            ContextHolder holder = NamespaceContextHolder.get(namespace, node);
            holder.setDispatchScheduler(Schedulers.immediate());
            holder.setClusterScheduler(Schedulers.immediate());
        }

        private PublishProcessor processor() {
            PublishProcessor processor = new PublishProcessor();
            processor.setNamespace(namespace);
            processor.setNode(node);
            return processor;
        }

        private FakeClusterRegistry clusterRegistry() {
            return clusterRegistry;
        }

        private TopicRegistry topicRegistry() {
            return topicRegistry;
        }

        private MessageRegistry messageRegistry() {
            return messageRegistry;
        }

        private int publishedCount() {
            return publishedCount;
        }

        private void close() {
            aclExecutor.shutdown();
        }

        @Override
        public MqttConfiguration getConfiguration() {
            return config;
        }

        @Override
        public plus.jmqx.broker.mqtt.retry.TimeAckManager getTimeAckManager() {
            return null;
        }

        @Override
        public ClusterRegistry getClusterRegistry() {
            return clusterRegistry;
        }

        @Override
        public plus.jmqx.broker.mqtt.registry.EventRegistry getEventRegistry() {
            return null;
        }

        @Override
        public SessionRegistry getSessionRegistry() {
            return sessionRegistry;
        }

        @Override
        public TopicRegistry getTopicRegistry() {
            return topicRegistry;
        }

        @Override
        public SharedSubscriptionRegistry getSharedSubscriptionRegistry() {
            return sharedSubscriptionRegistry;
        }

        @Override
        public SharedSubscriptionDispatcher getSharedSubscriptionDispatcher() {
            return sharedSubscriptionDispatcher;
        }

        @Override
        public MessageRegistry getMessageRegistry() {
            return messageRegistry;
        }

        @Override
        public plus.jmqx.broker.mqtt.message.MessageDispatcher getMessageDispatcher() {
            return null;
        }

        @Override
        public AclManager getAclManager() {
            return null;
        }

        @Override
        public AclExecutor getAclExecutor() {
            return aclExecutor;
        }

        @Override
        public plus.jmqx.broker.auth.AuthManager getAuthManager() {
            return null;
        }

        @Override
        public plus.jmqx.broker.auth.AuthExecutor getAuthExecutor() {
            return null;
        }

        @Override
        public EnhancedAuthRegistry getEnhancedAuthRegistry() {
            return null;
        }

        @Override
        public EnhancedAuthExecutor getEnhancedAuthExecutor() {
            return null;
        }

        @Override
        public void dispatch(Consumer<PlatformDispatcher> consumer) {
            consumer.accept(new PlatformDispatcher() {
                @Override
                public Mono<Void> onConnect(ConnectMessage message) {
                    return Mono.empty();
                }

                @Override
                public Mono<Void> onDisconnect(DisconnectMessage message) {
                    return Mono.empty();
                }

                @Override
                public Mono<Void> onConnectionLost(ConnectionLostMessage message) {
                    return Mono.empty();
                }

                @Override
                public Mono<Void> onPublish(PublishMessage message) {
                    publishedCount++;
                    return Mono.empty();
                }
            });
        }

        @Override
        public void accept(MqttSession session, MessageWrapper<MqttMessage> wrapper) {
        }
    }

    /**
     * 记录集群扩散消息的假注册中心。
     */
    private static final class FakeClusterRegistry implements ClusterRegistry {

        private final List<ClusterMessage> spread = new ArrayList<>();

        @Override
        public void registry(MqttConfiguration.ClusterConfig config) {
        }

        @Override
        public Flux<ClusterMessage> handlerClusterMessage() {
            return Flux.empty();
        }

        @Override
        public Flux<ClusterStatus> clusterEvent() {
            return Flux.empty();
        }

        @Override
        public List<ClusterNode> getClusterNode() {
            return List.of();
        }

        @Override
        public Mono<Void> spreadMessage(ClusterMessage clusterMessage) {
            spread.add(clusterMessage);
            return Mono.empty();
        }

        @Override
        public Mono<Void> shutdown() {
            return Mono.empty();
        }
    }

    /**
     * 最小会话注册中心替身：定向投递找不到目标会话。
     */
    private static final class FakeSessionRegistry implements SessionRegistry {

        @Override
        public void close(MqttSession session) {
        }

        @Override
        public void registry(String clientId, MqttSession session) {
        }

        @Override
        public boolean exists(String clientId) {
            return false;
        }

        @Override
        public MqttSession get(String clientId) {
            return null;
        }

        @Override
        public Integer counts() {
            return 0;
        }

        @Override
        public Collection<MqttSession> getChannels() {
            return List.of();
        }
    }
}
