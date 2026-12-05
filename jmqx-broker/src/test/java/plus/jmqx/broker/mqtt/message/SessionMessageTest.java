package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 离线/待发 {@link SessionMessage} 的属性保真测试。
 *
 * @author maxid
 * @since 2026/12/5
 */
class SessionMessageTest {

    @Test
    void ofPreservesRetainUserPropertiesAndIdentifiersForV5() {
        MqttSession session = session(MqttVersion.MQTT_5.protocolLevel());
        MqttPublishMessage source = source();
        try {
            SessionMessage message = SessionMessage.of("c1", source);
            assertTrue(message.isRetain());
            assertEquals(List.of(42), message.getSubscriptionIdentifiers());

            MqttPublishMessage delivery = message.toPublishMessage(session);
            try {
                assertTrue(delivery.fixedHeader().isRetain());
                MqttProperties properties = delivery.variableHeader().properties();
                assertNotNull(properties);

                List<? extends MqttProperties.MqttProperty> userProperties = properties.getProperties(
                        MqttProperties.MqttPropertyType.USER_PROPERTY.value());
                assertEquals(1, userProperties.size());
                MqttProperties.StringPair pair =
                        (MqttProperties.StringPair) userProperties.get(0).value();
                assertEquals("k", pair.key);
                assertEquals("v", pair.value);

                List<? extends MqttProperties.MqttProperty> identifiers = properties.getProperties(
                        MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value());
                assertEquals(1, identifiers.size());
                assertEquals(42, ((MqttProperties.IntegerProperty) identifiers.get(0)).value());
            } finally {
                MessageUtils.safeRelease(delivery);
            }
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void toPublishMessageKeepsRetainButDropsPropertiesForV3() {
        MqttSession session = session(MqttVersion.MQTT_3_1_1.protocolLevel());
        MqttPublishMessage source = source();
        try {
            SessionMessage message = SessionMessage.of("c1", source);

            MqttPublishMessage delivery = message.toPublishMessage(session);
            try {
                assertTrue(delivery.fixedHeader().isRetain());
                assertSame(MqttProperties.NO_PROPERTIES, delivery.variableHeader().properties());
            } finally {
                MessageUtils.safeRelease(delivery);
            }
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void roundTripsAllPublishPropertiesAndExpiry() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), 1));
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "application/json"));
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/t"));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.CORRELATION_DATA.value(), new byte[]{1, 2}));
        properties.add(new MqttProperties.UserProperty("k", "v1"));
        properties.add(new MqttProperties.UserProperty("k", "v2"));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 30));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 7));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 1, "s/t", Unpooled.wrappedBuffer(new byte[]{9}), properties);

        try {
            SessionMessage stored = SessionMessage.of("c1", source, System.currentTimeMillis());
            MqttSession session = MqttConnection.init(null, null).currentSession();
            session.setClientId("c1");
            session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
            MqttPublishMessage delivery = stored.toPublishMessage(session);
            try {
                MqttProperties delivered = delivery.variableHeader().properties();
                assertEquals(1, ((MqttProperties.IntegerProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value())).value().intValue());
                assertEquals("application/json", ((MqttProperties.StringProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.CONTENT_TYPE.value())).value());
                assertEquals("r/t", ((MqttProperties.StringProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value())).value());
                assertArrayEquals(new byte[]{1, 2}, ((MqttProperties.BinaryProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.CORRELATION_DATA.value())).value());
                assertEquals(2, delivered.getProperties(
                        MqttProperties.MqttPropertyType.USER_PROPERTY.value()).size());
                assertEquals(7, ((MqttProperties.IntegerProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())).value().intValue());
                long remaining = ((MqttProperties.IntegerProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value())).value().longValue();
                assertTrue(remaining >= 29L && remaining <= 30L);
            } finally {
                MessageUtils.safeRelease(delivery);
            }
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void expiredMessageReturnsNull() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 1));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 1, "s/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        try {
            SessionMessage stored = SessionMessage.of("c1", source, 1000L);
            MqttSession session = MqttConnection.init(null, null).currentSession();
            session.setClientId("c1");
            session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
            assertNull(stored.toPublishMessage(session));
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    private static MqttSession session(byte protocolVersion) {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("c1");
        session.setProtocolVersion(protocolVersion);
        return session;
    }

    private static MqttPublishMessage source() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.UserProperty("k", "v"));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 42));
        return MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE, true, 7, "t/s",
                Unpooled.wrappedBuffer(new byte[]{1}), properties);
    }
}
