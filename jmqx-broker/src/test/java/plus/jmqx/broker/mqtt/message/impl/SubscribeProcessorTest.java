package plus.jmqx.broker.mqtt.message.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscribeProcessorTest {

    @Test
    void grantedQosIsCappedByServerMaximum() {
        assertEquals(1, SubscribeProcessor.grantedQos(2, 1));
        assertEquals(0, SubscribeProcessor.grantedQos(1, 0));
        assertEquals(2, SubscribeProcessor.grantedQos(2, 2));
    }

    @Test
    void reasonCodeClassificationAcceptsOnlyGrantedQos() {
        assertTrue(SubscribeProcessor.isGrantedReasonCode(0));
        assertTrue(SubscribeProcessor.isGrantedReasonCode(1));
        assertTrue(SubscribeProcessor.isGrantedReasonCode(2));
        assertFalse(SubscribeProcessor.isGrantedReasonCode(-121)); // v5 0x87
        assertFalse(SubscribeProcessor.isGrantedReasonCode(-128)); // v3 0x80
        assertFalse(SubscribeProcessor.isGrantedReasonCode(3));
    }
}
