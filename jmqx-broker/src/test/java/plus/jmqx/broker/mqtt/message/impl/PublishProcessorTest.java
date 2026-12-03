package plus.jmqx.broker.mqtt.message.impl;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PublishProcessorTest {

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
}
