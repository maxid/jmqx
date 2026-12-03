package plus.jmqx.broker.mqtt.message.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SubscribeProcessorTest {

    @Test
    void grantedQosIsCappedByServerMaximum() {
        assertEquals(1, SubscribeProcessor.grantedQos(2, 1));
        assertEquals(0, SubscribeProcessor.grantedQos(1, 0));
        assertEquals(2, SubscribeProcessor.grantedQos(2, 2));
    }
}
