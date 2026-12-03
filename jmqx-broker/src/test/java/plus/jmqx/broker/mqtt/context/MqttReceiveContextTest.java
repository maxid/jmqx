package plus.jmqx.broker.mqtt.context;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MqttReceiveContext DISCONNECT 意图记录门禁测试
 *
 * @author maxid
 * @since 2026/12/3
 */
class MqttReceiveContextTest {

    private MqttMessage disconnect() {
        return MqttMessageBuilders.disconnect().reasonCode((byte) 0x00).build();
    }

    @Test
    void initSessionDoesNotRecordDisconnect() {
        MqttSession session = new MqttSession();
        session.setStatus(SessionStatus.INIT);

        assertFalse(MqttReceiveContext.shouldRecordDisconnect(session, disconnect()));
    }

    @Test
    void nullSessionDoesNotRecordDisconnect() {
        assertFalse(MqttReceiveContext.shouldRecordDisconnect(null, disconnect()));
    }

    @Test
    void onlineSessionRecordsDisconnect() {
        MqttSession session = new MqttSession();
        session.setStatus(SessionStatus.ONLINE);

        assertTrue(MqttReceiveContext.shouldRecordDisconnect(session, disconnect()));
    }

    @Test
    void onlineSessionIgnoresPingreq() {
        MqttSession session = new MqttSession();
        session.setStatus(SessionStatus.ONLINE);

        assertFalse(MqttReceiveContext.shouldRecordDisconnect(session, MqttMessageBuilder.pingMessage()));
    }

}
