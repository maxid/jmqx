package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MqttConnectionSendPublishTest {

    @Test
    void qos0SendWithoutConnectionReturnsNotOwnerAndReleases() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0);

        assertEquals(PublishResult.NOT_OWNER, connection.sendPublish(message));
        assertEquals(0, message.refCnt());
    }

    @Test
    void qos1SendWithoutConnectionReturnsNotSentAndKeepsOwnership() {
        TimeAckManager ackManager = new TimeAckManager(5, TimeUnit.SECONDS, 128);
        MqttConnection connection = MqttConnection.init(null, ackManager);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 1);
        try {
            assertEquals(PublishResult.NOT_SENT, connection.sendPublish(message));
            assertEquals(1, message.refCnt());
        } finally {
            MessageUtils.safeRelease(message);
            ackManager.stop();
        }
    }

    @Test
    void qos1SendWithWrongBindingReturnsNotOwner() {
        MqttConnection connection = MqttConnection.init(null, null);
        connection.currentSession().setMqttConnection(MqttConnection.init(null, null));
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 1);

        assertEquals(PublishResult.NOT_OWNER, connection.sendPublish(message));
        assertEquals(0, message.refCnt());
    }

    private static MqttPublishMessage publish(MqttQoS qos, int packetId) {
        return MqttMessageBuilder.publishMessage(false, qos, packetId, "t/1",
                Unpooled.wrappedBuffer(new byte[]{1}));
    }
}
