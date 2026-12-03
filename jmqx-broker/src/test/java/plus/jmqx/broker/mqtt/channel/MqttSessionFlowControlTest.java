package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttSessionFlowControlTest {

    private TimeAckManager ackManager;
    private RecordingConnection connection;
    private MqttSession session;

    @BeforeEach
    void setUp() {
        ackManager = new TimeAckManager(5, TimeUnit.SECONDS, 128);
        connection = new RecordingConnection(ackManager);
        session = MqttSession.placeholder(connection, ackManager);
        connection.attach(session);
    }

    @AfterEach
    void tearDown() {
        for (MqttPublishMessage message : connection.sent) {
            MessageUtils.safeRelease(message);
        }
        ackManager.stop();
    }

    @Test
    void pendingMessagesAreDrainedInFifoOrderAfterAck() {
        session.configureOutbound(1, 10);

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1)));
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2)));
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/3", MqttQoS.AT_LEAST_ONCE, 3)));
        assertEquals(1, connection.sent.size());
        assertEquals(2, session.pendingCount());

        session.onOutboundAck(1, connection);
        assertEquals(2, connection.sent.size());
        assertEquals("t/2", connection.sent.get(1).variableHeader().topicName());
        assertEquals(1, session.pendingCount());

        int secondPacketId = connection.sent.get(1).variableHeader().packetId();
        session.onOutboundAck(secondPacketId, connection);
        assertEquals(3, connection.sent.size());
        assertEquals("t/3", connection.sent.get(2).variableHeader().topicName());
        assertEquals(0, session.pendingCount());
    }

    @Test
    void queueLimitDropsNewMessageAndRecordsOwnerLoss() {
        session.configureOutbound(1, 1);

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1)));
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2)));
        assertEquals(PublishResult.NOT_OWNER,
                session.sendPublish(publish("t/3", MqttQoS.AT_LEAST_ONCE, 3)));
        assertEquals(1, session.pendingCount());
    }

    @Test
    void notSentMessageIsQueuedAndDrainedLater() {
        session.configureOutbound(1, 10);
        connection.next = PublishResult.NOT_SENT;

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1)));
        assertEquals(1, session.pendingCount());
        assertTrue(connection.sent.isEmpty());

        connection.next = PublishResult.SUBMITTED;
        session.drainOutbound();
        assertEquals(1, connection.sent.size());
        assertEquals(0, session.pendingCount());
    }

    @Test
    void qos0MessageBypassesPendingQueue() {
        session.configureOutbound(1, 10);

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/0", MqttQoS.AT_MOST_ONCE, 0)));
        assertEquals(1, connection.sent.size());
        assertEquals(0, session.pendingCount());
    }

    @Test
    void takeoverKeepsPendingButClearsInflight() {
        session.configureOutbound(1, 10);
        session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1));
        session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2));

        session.clearOutboundInflight();

        assertEquals(0, session.inflightCount());
        assertEquals(1, session.pendingCount());
    }

    private static MqttPublishMessage publish(String topic, MqttQoS qos, int packetId) {
        return MqttMessageBuilder.publishMessage(false, qos, packetId, topic,
                Unpooled.wrappedBuffer(new byte[]{1}));
    }

    private static final class RecordingConnection extends MqttConnection {

        private final List<MqttPublishMessage> sent = new ArrayList<>();
        private PublishResult next = PublishResult.SUBMITTED;

        private RecordingConnection(TimeAckManager ackManager) {
            super(null, ackManager);
        }

        @Override
        public PublishResult sendPublish(MqttPublishMessage message) {
            if (next == PublishResult.SUBMITTED) {
                sent.add(message);
            } else if (next == PublishResult.TOO_LARGE || next == PublishResult.NOT_OWNER) {
                MessageUtils.safeRelease(message);
            }
            return next;
        }
    }
}
