package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ConnectProcessorEnhancedAuthTest {

    @Test
    void authFailureCodeMapsMalformedPacket() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_MALFORMED_PACKET,
                ConnectProcessor.authFailureCode((byte) 0x81));
    }

    @Test
    void authFailureCodeMapsProtocolError() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                ConnectProcessor.authFailureCode((byte) 0x82));
    }

    @Test
    void authFailureCodeMapsCredentialsToNotAuthorized() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                ConnectProcessor.authFailureCode((byte) 0x87));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                ConnectProcessor.authFailureCode((byte) 0x00));
    }
}
