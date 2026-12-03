package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection.InboundQuota;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttConnectionFlowControlTest {

    @Test
    void inboundQuotaIsExclusiveAndReleasedByPacketId() {
        MqttConnection connection = MqttConnection.init(null, null);

        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(2, 1));
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(2, 2));
        assertEquals(InboundQuota.EXCEEDED, connection.tryAcquireInbound(2, 3));

        connection.releaseInbound(1);
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(2, 3));
        assertEquals(InboundQuota.EXCEEDED, connection.tryAcquireInbound(2, 4));
    }

    @Test
    void duplicateOrUnknownReleaseIsNoOp() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(1, 7));

        connection.releaseInbound(7);
        connection.releaseInbound(7);
        connection.releaseInbound(99);

        // 只释放了一次，仍可再获取一个名额
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(1, 8));
        assertEquals(InboundQuota.EXCEEDED, connection.tryAcquireInbound(1, 9));
    }

    @Test
    void duplicatePacketIdDoesNotConsumeQuota() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(2, 7));
        assertEquals(InboundQuota.DUPLICATE, connection.tryAcquireInbound(2, 7));
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(2, 8));
    }

    @Test
    void nonPositiveLimitFallsBackToDefault() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(0, 1));
        connection.releaseInbound(1);
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(-1, 1));
    }

    @Test
    void releasedPacketIdCanBeReused() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(1, 1));
        connection.releaseInbound(1);
        assertEquals(InboundQuota.ACQUIRED, connection.tryAcquireInbound(1, 1));
    }

    @Test
    void isV5FollowsSessionProtocolVersion() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertFalse(connection.isV5());

        connection.currentSession().setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        assertTrue(connection.isV5());
    }

    @Test
    void supersededConnectionReturnsNotOwner() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttPublishMessage message = MqttMessageBuilder.publishMessage(
                false, MqttQoS.AT_LEAST_ONCE, 1, "t", Unpooled.wrappedBuffer(new byte[]{1}));

        connection.markSuperseded();

        assertEquals(PublishResult.NOT_OWNER, connection.sendPublish(message));
    }

    @Test
    void packetLargerThanClientMaximumIsRejected() {
        MqttConnection connection = MqttConnection.init(null, null);
        connection.currentSession().setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        connection.configureFlowControl(
                new ServerCapabilities(1024, 10, 2, 16, null, true, false), 10, 10, 0);

        MqttPublishMessage message = MqttMessageBuilder.publishMessage(
                false, MqttQoS.AT_LEAST_ONCE, 1, "topic", Unpooled.wrappedBuffer(new byte[64]));

        assertEquals(PublishResult.TOO_LARGE, connection.sendPublish(message));
    }
}
