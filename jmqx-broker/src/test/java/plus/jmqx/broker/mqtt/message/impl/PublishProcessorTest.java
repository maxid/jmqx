package plus.jmqx.broker.mqtt.message.impl;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        assertEquals((byte) 0x10, PublishProcessor.publishSuccessReasonCode(0));
        assertEquals((byte) 0x00, PublishProcessor.publishSuccessReasonCode(2));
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
}
