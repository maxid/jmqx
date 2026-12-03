package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PubRecTest {

    private static final TimeAckManager ACK_MANAGER = new TimeAckManager(5, TimeUnit.SECONDS, 128);

    @AfterAll
    static void stopAckManager() {
        ACK_MANAGER.stop();
    }

    @Test
    void failedPubRecReleasesOutboundWithoutPubRel() {
        assertTrue(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x97)));
        assertFalse(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x00)));
        assertTrue(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x80)));
        assertFalse(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x7F)));
    }

    @Test
    void failedPubRecReleasesWithoutPubRel() {
        RecordingSession session = new RecordingSession();
        new CommonProcessor().process(wrapper(pubRec(3, (byte) 0x97), null), session, view());
        assertTrue(session.ackCalled);
        assertFalse(session.pubRelCalled);
    }

    @Test
    void successfulPubRecKeepsQuotaAndSendsPubRel() {
        RecordingSession session = new RecordingSession();
        new CommonProcessor().process(wrapper(pubRec(3, (byte) 0x00), null), session, view());
        assertFalse(session.ackCalled);
        assertTrue(session.pubRelCalled);
    }

    @Test
    void pubCompReleasesQuota() {
        RecordingSession session = new RecordingSession();
        MqttMessage pubComp = new MqttMessage(new MqttFixedHeader(
                MqttMessageType.PUBCOMP, false, MqttQoS.AT_MOST_ONCE, false, 0x02),
                MqttMessageIdVariableHeader.from(3));
        new CommonProcessor().process(wrapper(pubComp, null), session, view());
        assertTrue(session.ackCalled);
    }

    private static ContextView view() {
        ReceiveContext<?> context = (ReceiveContext<?>) java.lang.reflect.Proxy.newProxyInstance(
                PubRecTest.class.getClassLoader(), new Class<?>[]{ReceiveContext.class},
                (proxy, method, args) -> {
                    if ("getTimeAckManager".equals(method.getName())) {
                        return ACK_MANAGER;
                    }
                    if (method.getReturnType() == boolean.class) {
                        return false;
                    }
                    return null;
                });
        return Context.of(ReceiveContext.class, context);
    }

    private static MessageWrapper<MqttMessage> wrapper(MqttMessage message, MqttConnection connection) {
        MessageWrapper<MqttMessage> wrapper = new MessageWrapper<>(message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        return wrapper;
    }

    private static final class RecordingSession extends MqttSession {
        private boolean ackCalled;
        private boolean pubRelCalled;

        @Override
        public void onOutboundAck(int packetId, MqttConnection source) {
            ackCalled = true;
        }

        @Override
        public boolean writePublishRel(int packetId, MqttConnection expectedOwner) {
            pubRelCalled = true;
            return true;
        }
    }

    private static MqttPubAckMessage pubRec(int messageId, byte reasonCode) {
        MqttFixedHeader fixed = new MqttFixedHeader(
                MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 0x02);
        MqttPubReplyMessageVariableHeader header = new MqttPubReplyMessageVariableHeader(
                messageId, reasonCode, MqttProperties.NO_PROPERTIES);
        return new MqttPubAckMessage(fixed, header);
    }
}
