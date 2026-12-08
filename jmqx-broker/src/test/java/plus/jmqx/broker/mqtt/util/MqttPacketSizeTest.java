package plus.jmqx.broker.mqtt.util;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.AttributeKey;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;

import java.util.List;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CORRELATION_DATA;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttPacketSizeTest {

    private static final byte MQTT_5 = MqttVersion.MQTT_5.protocolLevel();
    private static final byte MQTT_3 = MqttVersion.MQTT_3_1_1.protocolLevel();

    @Test
    void publishSizeMatchesNettyV5Encoding() {
        MqttPublishMessage message = publish(sampleProperties());
        try {
            // 先算 actual：编码会消耗消息，之后不能再由 MqttPacketSize 读取 payload
            int actual = MqttPacketSize.publishSize(message, MQTT_5);
            int expected = encodedBytes(message, MqttVersion.MQTT_5);
            assertEquals(expected, actual);
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void publishSizeMatchesNettyV3EncodingIgnoringV5Properties() {
        MqttPublishMessage message = publish(sampleProperties());
        try {
            int actual = MqttPacketSize.publishSize(message, MQTT_3);
            int expected = encodedBytes(message, MqttVersion.MQTT_3_1_1);
            assertEquals(expected, actual);
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void publishSizeWithEmptyPropertiesMatchesNetty() {
        MqttProperties[] empty = {MqttProperties.NO_PROPERTIES, new MqttProperties()};
        for (MqttProperties properties : empty) {
            MqttPublishMessage message = publish(properties);
            try {
                int actual = MqttPacketSize.publishSize(message, MQTT_5);
                int expected = encodedBytes(message, MqttVersion.MQTT_5);
                assertEquals(expected, actual);
            } finally {
                MessageUtils.safeRelease(message);
            }
        }
    }

    @Test
    void connAckSizeMatchesNettyV5Encoding() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, null, ServerCapabilities.defaults());
        int actual = MqttPacketSize.connAckSize(ack, MQTT_5);
        int expected = encodedBytes(ack, MqttVersion.MQTT_5);
        assertEquals(expected, actual);
    }

    @Test
    void subscriptionIdentifierBoundariesMatchNetty() {
        int[] values = {127, 128, 16383, 16384};
        for (int value : values) {
            MqttProperties properties = new MqttProperties();
            properties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER.value(), value));
            MqttPublishMessage message = publish(properties);
            try {
                int actual = MqttPacketSize.publishSize(message, MQTT_5);
                int expected = encodedBytes(message, MqttVersion.MQTT_5);
                assertEquals(expected, actual, "subscription identifier " + value);
            } finally {
                MessageUtils.safeRelease(message);
            }
        }
    }

    @Test
    void unknownPropertyIdThrowsIllegalArgumentException() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(0x7F, 1));
        MqttPublishMessage message = publish(properties);
        try {
            assertThrows(IllegalArgumentException.class,
                    () -> MqttPacketSize.publishSize(message, MQTT_5));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void nullStringPropertiesSizedAsEmpty() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(CONTENT_TYPE.value(), null));
        properties.add(new MqttProperties.UserProperty(null, null));
        MqttPublishMessage message = publish(properties);
        try {
            int actual = MqttPacketSize.publishSize(message, MQTT_5);
            int expected = encodedBytes(message, MqttVersion.MQTT_5);
            assertEquals(expected, actual);
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void controlPacketSizesMatchNettyV5Encoding() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), "SCRAM-SHA-256"));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), new byte[]{1, 2, 3}));
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.REASON_STRING.value(), "reason"));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        List<MqttMessage> messages = List.of(
                MqttMessageBuilder.authMessage((byte) 0x18, properties),
                MqttMessageBuilder.publishAckMessage(7, (byte) 0x87, properties),
                MqttMessageBuilder.subAckMessage(7, List.of(0, 1)),
                MqttMessageBuilder.subAckMessage(7, List.of(0, 1), properties),
                MqttMessageBuilder.unsubAckMessage(7, List.of(0, 17), properties),
                MqttMessageBuilder.disconnectMessage((byte) 0x82, properties));
        for (MqttMessage message : messages) {
            assertEquals(encodedBytes(message, MqttVersion.MQTT_5),
                    MqttPacketSize.messageSize(message, MQTT_5),
                    message.fixedHeader().messageType().name());
        }
    }

    @Test
    void variableLengthSizeBoundaries() {
        assertEquals(1, MqttPacketSize.variableLengthSize(0));
        assertEquals(1, MqttPacketSize.variableLengthSize(127));
        assertEquals(2, MqttPacketSize.variableLengthSize(128));
        assertEquals(2, MqttPacketSize.variableLengthSize(16383));
        assertEquals(3, MqttPacketSize.variableLengthSize(16384));
        assertEquals(3, MqttPacketSize.variableLengthSize(2097151));
        assertEquals(4, MqttPacketSize.variableLengthSize(2097152));
        assertEquals(4, MqttPacketSize.variableLengthSize(268435455));
        assertThrows(IllegalArgumentException.class, () -> MqttPacketSize.variableLengthSize(268435456));
        assertThrows(IllegalArgumentException.class, () -> MqttPacketSize.variableLengthSize(-1));
    }

    @Test
    void subscriptionIdentifierAboveMaxVariableLengthThrows() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER.value(), 268435456));
        MqttPublishMessage message = publish(properties);
        try {
            assertThrows(IllegalArgumentException.class,
                    () -> MqttPacketSize.publishSize(message, MQTT_5));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    private static MqttProperties sampleProperties() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), 3));
        properties.add(new MqttProperties.StringProperty(CONTENT_TYPE.value(), "text/plain"));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        properties.add(new MqttProperties.BinaryProperty(CORRELATION_DATA.value(), new byte[]{1, 2, 3}));
        return properties;
    }

    private static MqttPublishMessage publish(MqttProperties properties) {
        return MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 7, "a/b", Unpooled.wrappedBuffer(new byte[]{1, 2, 3}), properties);
    }

    private static int encodedBytes(MqttMessage message, MqttVersion version) {
        EmbeddedChannel channel = new EmbeddedChannel(MqttEncoder.INSTANCE);
        channel.attr(AttributeKey.valueOf("NETTY_CODEC_MQTT_VERSION")).set(version);
        try {
            assertTrue(channel.writeOutbound(message));
            ByteBuf encoded = channel.readOutbound();
            try {
                return encoded.readableBytes();
            } finally {
                encoded.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
