package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetainMessageTest {

    @Test
    void ofHandlesNullProperties() {
        // 集群/API/Jackson 路径构造的 PUBLISH 可能没有属性头
        MqttPublishMessage source = new MqttPublishMessage(
                new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_MOST_ONCE, false, 0),
                new MqttPublishVariableHeader("t", 0, null),
                Unpooled.wrappedBuffer(new byte[]{1}));
        try {
            RetainMessage retain = assertDoesNotThrow(() -> RetainMessage.of(source));
            assertEquals("t", retain.getTopic());
            assertEquals("{}", retain.getUserProperties());
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void doesNotDowngradeWhenPacketIdExhausted() {
        RetainMessage retain = RetainMessage.builder()
                .topic("t").qos(1).body(new byte[]{1}).build();
        MqttSession exhausted = new MqttSession() {
            @Override
            public int generateMessageId() {
                return -1;
            }
        };
        assertNull(retain.toPublishMessage(exhausted, 1));
    }

    @Test
    void roundTripsAllPublishPropertiesAndExpires() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/t"));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.CORRELATION_DATA.value(), new byte[]{3}));
        properties.add(new MqttProperties.UserProperty("k", "v1"));
        properties.add(new MqttProperties.UserProperty("k", "v2"));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 30));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 7));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                true, 1, "r/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        try {
            RetainMessage retain = RetainMessage.of(source, System.currentTimeMillis());
            assertTrue(retain.getProperties().getSubscriptionIdentifiers().isEmpty());
            MqttSession session = MqttConnection.init(null, null).currentSession();
            session.setClientId("c1");
            session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
            MqttPublishMessage delivery = retain.toPublishMessage(session, 1);
            try {
                assertEquals(2, delivery.variableHeader().properties().getProperties(
                        MqttProperties.MqttPropertyType.USER_PROPERTY.value()).size());
                assertEquals("r/t", ((MqttProperties.StringProperty) delivery.variableHeader()
                        .properties().getProperty(MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value())).value());
                assertTrue(delivery.variableHeader().properties().getProperties(
                        MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()).isEmpty());
            } finally {
                MessageUtils.safeRelease(delivery);
            }
            RetainMessage expired = RetainMessage.of(source, 0L);
            assertNull(expired.toPublishMessage(session, 1));
        } finally {
            MessageUtils.safeRelease(source);
        }
    }
}
