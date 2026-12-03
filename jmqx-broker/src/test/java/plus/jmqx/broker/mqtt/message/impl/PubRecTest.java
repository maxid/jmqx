package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PubRecTest {

    @Test
    void failedPubRecReleasesOutboundWithoutPubRel() {
        assertTrue(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x97)));
        assertFalse(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x00)));
        assertTrue(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x80)));
        assertFalse(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x7F)));
    }

    private static MqttPubAckMessage pubRec(int messageId, byte reasonCode) {
        MqttFixedHeader fixed = new MqttFixedHeader(
                MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 0x02);
        MqttPubReplyMessageVariableHeader header = new MqttPubReplyMessageVariableHeader(
                messageId, reasonCode, MqttProperties.NO_PROPERTIES);
        return new MqttPubAckMessage(fixed, header);
    }
}
