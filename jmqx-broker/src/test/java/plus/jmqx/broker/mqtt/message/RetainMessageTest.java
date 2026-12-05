package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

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
}
