package plus.jmqx.broker.mqtt.channel;

import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttConnectionFlowControlTest {

    @Test
    void inboundQuotaIsExclusiveAndReleasedByPacketId() {
        MqttConnection connection = MqttConnection.init(null, null);

        assertTrue(connection.tryAcquireInbound(2, 1));
        assertTrue(connection.tryAcquireInbound(2, 2));
        assertFalse(connection.tryAcquireInbound(2, 3));

        connection.releaseInbound(1);
        assertTrue(connection.tryAcquireInbound(2, 3));
        assertFalse(connection.tryAcquireInbound(2, 4));
    }

    @Test
    void duplicateOrUnknownReleaseIsNoOp() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertTrue(connection.tryAcquireInbound(1, 7));

        connection.releaseInbound(7);
        connection.releaseInbound(7);
        connection.releaseInbound(99);

        // 只释放了一次，仍可再获取一个名额
        assertTrue(connection.tryAcquireInbound(1, 8));
        assertFalse(connection.tryAcquireInbound(1, 9));
    }

    @Test
    void duplicatePacketIdDoesNotConsumeQuota() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertTrue(connection.tryAcquireInbound(2, 7));
        assertFalse(connection.tryAcquireInbound(2, 7));

        // 仍有两个名额：一个给 7，一个给 8
        assertTrue(connection.tryAcquireInbound(2, 8));
    }

    @Test
    void isV5FollowsSessionProtocolVersion() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertFalse(connection.isV5());

        connection.currentSession().setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        assertTrue(connection.isV5());
    }
}
