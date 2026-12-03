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

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CORRELATION_DATA;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttPacketSizeTest {

    @Test
    void publishSizeMatchesNettyV5Encoding() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), 3));
        properties.add(new MqttProperties.StringProperty(CONTENT_TYPE.value(), "text/plain"));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        properties.add(new MqttProperties.BinaryProperty(CORRELATION_DATA.value(), new byte[]{1, 2, 3}));

        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 7, "a/b", Unpooled.wrappedBuffer(new byte[]{1, 2, 3}), properties);
        try {
            assertEquals(encodedBytes(message), MqttPacketSize.publishSize(message,
                    MqttVersion.MQTT_5.protocolLevel()));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void connAckSizeMatchesNettyV5Encoding() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, null, ServerCapabilities.defaults());
        assertEquals(encodedBytes(ack), MqttPacketSize.connAckSize(ack,
                MqttVersion.MQTT_5.protocolLevel()));
    }

    private static int encodedBytes(MqttMessage message) {
        EmbeddedChannel channel = new EmbeddedChannel(MqttEncoder.INSTANCE);
        channel.attr(AttributeKey.valueOf("NETTY_CODEC_MQTT_VERSION")).set(MqttVersion.MQTT_5);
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
