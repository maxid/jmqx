package plus.jmqx.broker.mqtt.message.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CommonProcessorTest {

    @Test
    void missingPubRelCacheUsesPacketIdentifierNotFound() {
        assertEquals((byte) 0x92, CommonProcessor.pubCompReasonCode(false));
        assertEquals((byte) 0x00, CommonProcessor.pubCompReasonCode(true));
    }
}
