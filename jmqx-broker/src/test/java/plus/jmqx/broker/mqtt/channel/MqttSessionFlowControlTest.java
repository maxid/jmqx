package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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
    void sendPublishRejectsWrongExpectedOwner() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        MqttConnection other = MqttConnection.init(null, null);
        session.configureOutbound(10, 10);

        assertEquals(PublishResult.NOT_OWNER,
                session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1), other));
        assertEquals(0, session.pendingCount());
        assertEquals(0, session.inflightCount());
    }

    @Test
    void drainWithWrongOwnerLeavesPendingUntouched() {
        session.configureOutbound(1, 10);
        session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1));
        session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2));
        MqttConnection other = MqttConnection.init(null, null);

        session.drainOutbound(other);

        assertEquals(1, session.pendingCount());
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

    @Test
    void tooLargePendingMessageIsDroppedAndNextIsSent() {
        session.configureOutbound(1, 10);
        session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1));
        session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2));
        session.sendPublish(publish("t/3", MqttQoS.AT_LEAST_ONCE, 3));

        connection.results.add(PublishResult.TOO_LARGE);
        connection.results.add(PublishResult.SUBMITTED);
        session.onOutboundAck(1, connection);

        assertEquals(2, connection.sent.size());
        assertEquals("t/1", connection.sent.get(0).variableHeader().topicName());
        assertEquals("t/3", connection.sent.get(1).variableHeader().topicName());
        assertEquals(0, session.pendingCount());
    }

    @Test
    void duplicateAckDoesNotDrainTwice() {
        session.configureOutbound(1, 10);
        session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1));
        session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2));
        // 推进生成器，避免 drain 复用到 1，确保第二次 ACK 1 是真正的重复 ACK
        session.generateMessageId();

        session.onOutboundAck(1, connection);
        session.onOutboundAck(1, connection);

        assertEquals(2, connection.sent.size());
        assertEquals("t/2", connection.sent.get(1).variableHeader().topicName());
    }

    @Test
    void publishRelExhaustionReleasesOutboundQuota() {
        class ExhaustingConnection extends MqttConnection {

            private Runnable exhausted;

            private ExhaustingConnection() {
                super(null, ackManager);
            }

            @Override
            public PublishResult sendPublish(MqttPublishMessage message) {
                MessageUtils.safeRelease(message);
                return PublishResult.SUBMITTED;
            }

            @Override
            public boolean write(io.netty.handler.codec.mqtt.MqttMessage message,
                                 boolean retry, Runnable onRetryExhausted) {
                this.exhausted = onRetryExhausted;
                return true;
            }

            private void exhaust() {
                exhausted.run();
            }
        }
        ExhaustingConnection owner = new ExhaustingConnection();
        MqttSession s = MqttSession.placeholder(owner, ackManager);
        owner.attach(s);
        s.configureOutbound(1, 10);

        assertEquals(PublishResult.SUBMITTED, s.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1)));
        assertEquals(1, s.inflightCount());
        assertTrue(s.writePublishRel(1, owner));

        owner.exhaust();

        assertEquals(0, s.inflightCount());
    }

    @Test
    void sessionMessageDoesNotDowngradeWhenPacketIdExhausted() {
        SessionMessage message = SessionMessage.builder()
                .clientId("c").topic("t").qos(1).body(new byte[]{1}).build();
        MqttSession exhausted = new MqttSession() {
            @Override
            public int generateMessageId() {
                return -1;
            }
        };
        assertNull(message.toPublishMessage(exhausted));
    }

    @Test
    void drainKeepsPendingQosMessageWhenPacketIdExhausted() throws Exception {
        session.configureOutbound(1, 10);
        // 让 generateMessageId 在扫描 65535 个 id 后返回 -1
        java.lang.reflect.Field cacheField = MqttSession.class.getDeclaredField("qos2MsgCache");
        cacheField.setAccessible(true);
        // 用只读占位 Map 模拟 ID 全占满，避免违反缓存元素契约
        java.util.Map<Integer, MqttSession.Qos2CacheEntry> cache = new java.util.AbstractMap<>() {
            @Override
            public boolean containsKey(Object key) {
                return true;
            }

            @Override
            public java.util.Set<Entry<Integer, MqttSession.Qos2CacheEntry>> entrySet() {
                return java.util.Collections.emptySet();
            }

            @Override
            public int size() {
                return 65535;
            }
        };
        cacheField.set(session, cache);

        session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1));
        session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2));
        java.lang.reflect.Field pendingField = MqttSession.class.getDeclaredField("outboundPending");
        pendingField.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.ArrayDeque<SessionMessage> pending =
                (java.util.ArrayDeque<SessionMessage>) pendingField.get(session);
        pending.getFirst().setPacketId(0);
        session.onOutboundAck(1, connection);

        assertEquals(1, connection.sent.size());
        assertEquals(MqttQoS.AT_LEAST_ONCE, connection.sent.get(0).fixedHeader().qosLevel());
        assertEquals(1, session.pendingCount());
        assertEquals(0, session.inflightCount());
    }

    private static MqttPublishMessage publish(String topic, MqttQoS qos, int packetId) {
        return MqttMessageBuilder.publishMessage(false, qos, packetId, topic,
                Unpooled.wrappedBuffer(new byte[]{1}));
    }

    private static final class RecordingConnection extends MqttConnection {

        private final List<MqttPublishMessage> sent = new ArrayList<>();
        private final ArrayDeque<PublishResult> results = new ArrayDeque<>();
        private PublishResult next = PublishResult.SUBMITTED;

        private RecordingConnection(TimeAckManager ackManager) {
            super(null, ackManager);
        }

        @Override
        public PublishResult sendPublish(MqttPublishMessage message) {
            PublishResult result = results.isEmpty() ? next : results.pollFirst();
            if (result == PublishResult.SUBMITTED) {
                sent.add(message);
            } else if (result == PublishResult.TOO_LARGE || result == PublishResult.NOT_OWNER) {
                MessageUtils.safeRelease(message);
            }
            return result;
        }
    }
}
