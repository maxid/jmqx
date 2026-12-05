package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.ArrayList;
import java.util.List;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CORRELATION_DATA;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RESPONSE_TOPIC;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.USER_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PublishPropertiesTest {

    private static MqttPublishMessage message(MqttProperties properties) {
        return MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE, false, 1,
                "t/props", Unpooled.wrappedBuffer(new byte[]{1}), properties);
    }

    @Test
    void readsAllSupportedProperties() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(PAYLOAD_FORMAT_INDICATOR.value(), 1));
        properties.add(new MqttProperties.StringProperty(CONTENT_TYPE.value(), "application/json"));
        properties.add(new MqttProperties.StringProperty(RESPONSE_TOPIC.value(), "r/response"));
        properties.add(new MqttProperties.BinaryProperty(CORRELATION_DATA.value(), new byte[]{1, 2}));
        properties.add(new MqttProperties.UserProperty("k1", "v1"));
        properties.add(new MqttProperties.UserProperty("k1", "v2"));
        properties.add(new MqttProperties.IntegerProperty(PUBLICATION_EXPIRY_INTERVAL.value(), 10));
        MqttPublishMessage message = message(properties);
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 1000L);

            assertEquals(1, parsed.getPayloadFormat());
            assertEquals("application/json", parsed.getContentType());
            assertEquals("r/response", parsed.getResponseTopic());
            assertArrayEquals(new byte[]{1, 2}, parsed.getCorrelationData());
            assertEquals(List.of(new UserPropertyPair("k1", "v1"),
                    new UserPropertyPair("k1", "v2")), parsed.getUserProperties());
            assertEquals(11000L, parsed.expiryAtMillis());
            assertEquals(10L, parsed.remainingSeconds(1000L));
            assertFalse(parsed.expired(10999L));
            assertTrue(parsed.expired(11000L));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void ignoresTopicAliasButKeepsSubscriptionIdentifiers() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.TOPIC_ALIAS.value(), 3));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 7));
        MqttPublishMessage message = message(properties);
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 0L);
            assertEquals(List.of(7), parsed.getSubscriptionIdentifiers());
            MqttProperties delivery = parsed.toDeliveryProperties(0L, null);
            assertNull(delivery.getProperty(MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()));
            assertNull(delivery.getProperty(PUBLICATION_EXPIRY_INTERVAL.value()));
            assertEquals(7, ((MqttProperties.IntegerProperty) delivery.getProperty(
                    SUBSCRIPTION_IDENTIFIER.value())).value().intValue());
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void deliveryPropertiesContainRemainingExpiryAndExtras() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(PUBLICATION_EXPIRY_INTERVAL.value(), 10));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        MqttPublishMessage message = message(properties);
        MqttProperties extras = new MqttProperties();
        extras.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 9));
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 1000L);
            MqttProperties delivery = parsed.toDeliveryProperties(4500L, extras);

            assertEquals(7L, ((MqttProperties.IntegerProperty) delivery.getProperty(
                    PUBLICATION_EXPIRY_INTERVAL.value())).value().longValue());
            assertEquals("v", ((MqttProperties.UserProperty) delivery.getProperties(
                    USER_PROPERTY.value()).get(0)).value().value);
            assertEquals(9, ((MqttProperties.IntegerProperty) delivery.getProperty(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())).value().intValue());
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void fromWillUsesPublishTimeForExpiry() {
        MqttSession.Will will = MqttSession.Will.builder()
                .willTopic("w/t")
                .willMessage(new byte[]{1})
                .mqttQoS(MqttQoS.AT_LEAST_ONCE)
                .messageExpiryInterval(5)
                .payloadFormat((byte) 1)
                .contentType("text/plain")
                .responseTopic("r/t")
                .correlationData(new byte[]{3})
                .userProperties(java.util.Map.of("will", "yes"))
                .build();

        PublishProperties parsed = PublishProperties.fromWill(will, 2000L);

        assertEquals(7000L, parsed.expiryAtMillis());
        assertEquals(1, parsed.getPayloadFormat());
        assertEquals("text/plain", parsed.getContentType());
        assertEquals("r/t", parsed.getResponseTopic());
        assertArrayEquals(new byte[]{3}, parsed.getCorrelationData());
        assertEquals(List.of(new UserPropertyPair("will", "yes")), parsed.getUserProperties());
    }

    @Test
    void willExpiryDistinguishesAbsentFromZero() {
        MqttSession.Will absent = MqttSession.Will.builder()
                .willTopic("w/t")
                .build();
        assertNull(PublishProperties.fromWill(absent, 1000L).expiryAtMillis());

        MqttSession.Will zero = MqttSession.Will.builder()
                .willTopic("w/t")
                .messageExpiryInterval(0)
                .build();
        assertEquals(1000L, PublishProperties.fromWill(zero, 1000L).expiryAtMillis());
    }

    @Test
    void deliveryCorrelationDataDoesNotExposeInternalArray() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.BinaryProperty(CORRELATION_DATA.value(), new byte[]{1, 2}));
        MqttPublishMessage message = message(properties);
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 0L);
            MqttProperties delivery = parsed.toDeliveryProperties(0L, null);
            MqttProperties.BinaryProperty binaryProperty = (MqttProperties.BinaryProperty)
                    delivery.getProperty(CORRELATION_DATA.value());

            binaryProperty.value()[0] = 9;

            assertArrayEquals(new byte[]{1, 2}, parsed.getCorrelationData());
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void deliveryIncludesStoredAndExtraSubscriptionIdentifiers() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER.value(), 7));
        MqttProperties extras = new MqttProperties();
        extras.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER.value(), 9));
        MqttPublishMessage message = message(properties);
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 0L);
            MqttProperties delivery = parsed.toDeliveryProperties(0L, extras);

            List<Integer> identifiers = new ArrayList<>();
            for (MqttProperties.MqttProperty<?> property : delivery.getProperties(
                    SUBSCRIPTION_IDENTIFIER.value())) {
                identifiers.add(((MqttProperties.IntegerProperty) property).value());
            }
            assertEquals(List.of(7, 9), identifiers);
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    void legacyUserPropertiesJsonIsLossy() {
        PublishProperties parsed = new PublishProperties(null, null, null, null,
                List.of(new UserPropertyPair("k", "v1"), new UserPropertyPair("k", "v2")),
                null, List.of());

        assertEquals(1, parsed.userPropertiesAsMap().size());
        assertEquals("v2", parsed.userPropertiesAsMap().get("k"));
        assertEquals("{\"k\":\"v2\"}", parsed.userPropertiesAsJson());
    }

    @Test
    void ofLegacyParsesJsonAndHandlesEmptyInput() {
        PublishProperties valid = PublishProperties.ofLegacy(
                "{\"a\":\"1\",\"b\":\"2\"}", List.of(3));
        assertEquals(List.of(new UserPropertyPair("a", "1"),
                new UserPropertyPair("b", "2")), valid.getUserProperties());
        assertEquals(List.of(3), valid.getSubscriptionIdentifiers());
        assertNull(valid.expiryAtMillis());

        PublishProperties empty = PublishProperties.ofLegacy("{}", List.of());
        assertTrue(empty.getUserProperties().isEmpty());

        PublishProperties nullJson = PublishProperties.ofLegacy(null, null);
        assertTrue(nullJson.getUserProperties().isEmpty());
        assertTrue(nullJson.getSubscriptionIdentifiers().isEmpty());
    }

    @Test
    void emptyPublishPropertiesYieldNullFields() {
        MqttPublishMessage message = message(new MqttProperties());
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 1234L);

            assertNull(parsed.getPayloadFormat());
            assertNull(parsed.getContentType());
            assertNull(parsed.getResponseTopic());
            assertNull(parsed.getCorrelationData());
            assertTrue(parsed.getUserProperties().isEmpty());
            assertNull(parsed.expiryAtMillis());
            assertTrue(parsed.getSubscriptionIdentifiers().isEmpty());
            assertNull(parsed.remainingSeconds(1234L));
            assertFalse(parsed.expired(1234L));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void jacksonUtilRoundTripsVisibleProperties() {
        PublishProperties properties = new PublishProperties(
                1, "application/json", "r/topic", new byte[]{1, 2},
                List.of(new UserPropertyPair("trace", "a"), new UserPropertyPair("trace", "b")),
                123456789L, List.of(7));

        String json = JacksonUtil.bean2Json(properties);
        assertTrue(json.contains("\"expiryAtMillis\":123456789"), json);

        PublishProperties restored = JacksonUtil.json2Bean(json, PublishProperties.class);
        assertNotNull(restored, json);
        assertEquals(1, restored.getPayloadFormat());
        assertEquals("application/json", restored.getContentType());
        assertEquals("r/topic", restored.getResponseTopic());
        assertArrayEquals(new byte[]{1, 2}, restored.getCorrelationData());
        assertEquals(List.of(new UserPropertyPair("trace", "a"),
                new UserPropertyPair("trace", "b")), restored.getUserProperties());
        assertEquals(123456789L, restored.expiryAtMillis());
        assertEquals(List.of(7), restored.getSubscriptionIdentifiers());
    }

    @Test
    void expiredMessageStillDeliversZeroExpiry() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(PUBLICATION_EXPIRY_INTERVAL.value(), 1));
        MqttPublishMessage message = message(properties);
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 0L);

            MqttProperties delivery = parsed.toDeliveryProperties(2000L, null);

            assertEquals(0, ((MqttProperties.IntegerProperty) delivery.getProperty(
                    PUBLICATION_EXPIRY_INTERVAL.value())).value().intValue());
        } finally {
            MessageUtils.safeRelease(message);
        }
    }
}
