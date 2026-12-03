package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectMessage;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link ConnectProcessor#toConnectMessage} 须使用会话上的有效 Keep Alive（秒），
 * 即已应用 Server Keep Alive 覆盖后的值。
 */
class ConnectProcessorConnectMessageTest {

    /**
     * Keep Alive 取自会话有效值；clientId、username、协议名与级别来自会话与 CONNECT 头。
     */
    @Test
    void usesEffectiveSessionKeepAlive() {
        MqttSession session = new MqttSession();
        session.setClientId("dev-1");
        session.setUsername("user-1");
        session.setKeepalive(45L);
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_3_1_1.protocolName(),
                MqttVersion.MQTT_3_1_1.protocolLevel(),
                true,
                false,
                false,
                0,
                false,
                true,
                90);
        ConnectMessage message = ConnectProcessor.toConnectMessage(session, header);
        assertEquals("dev-1", message.getClientId());
        assertEquals("user-1", message.getUsername());
        assertEquals("MQTT", message.getProtocolName());
        assertEquals(4, message.getVersion());
        // 会话上的有效值优先于 CONNECT 头中的客户端声明
        assertEquals(45, message.getKeepAlive());
    }
}
