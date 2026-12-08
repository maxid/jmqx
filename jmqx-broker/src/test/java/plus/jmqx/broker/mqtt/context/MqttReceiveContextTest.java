package plus.jmqx.broker.mqtt.context;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.DecoderResult;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REASON_STRING;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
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

    @Test
    void resolveInboundAliasRewritesAndKeepsOnePayloadReference() {
        MqttConnection connection = onlineV5Connection();
        MqttSession session = connection.currentSession();
        MqttPublishMessage original = publish("alias/orchestrated", alias(1));

        MqttMessage effective = MqttReceiveContext.resolveInboundAlias(connection, session, original,
                new MqttConfiguration());
        try {
            assertNotNull(effective);
            assertNotSame(original, effective);
            MqttPublishMessage rewritten = (MqttPublishMessage) effective;
            assertEquals("alias/orchestrated", rewritten.variableHeader().topicName());
            // duplicate() 不新增引用：原始报文与生效消息共享 refCnt 1
            assertEquals(1, original.payload().refCnt());
            assertEquals(1, rewritten.payload().refCnt());
            // HeadIntercept 在 dispatch 时同步 retain，保证生效消息跨线程存活
            rewritten.payload().retain();
            assertEquals(2, rewritten.payload().refCnt());
            // 原始报文随后由入站框架在 onNext 返回后释放
            original.payload().release();
            assertEquals(1, rewritten.payload().refCnt());
            assertEquals(1, rewritten.payload().readableBytes());
            assertEquals((byte) 9, rewritten.payload().getByte(0));
        } finally {
            MessageUtils.safeRelease(effective);
        }
        assertEquals(0, original.payload().refCnt());
    }

    @Test
    void resolveInboundAliasDoesNotReleaseOnProtocolError() {
        MqttConnection connection = onlineV5Connection();
        MqttSession session = connection.currentSession();
        // 空 topic + 未登记的合法别名 -> PROTOCOL_ERROR
        MqttPublishMessage original = publish("", alias(3));

        MqttMessage effective = MqttReceiveContext.resolveInboundAlias(connection, session, original,
                new MqttConfiguration());

        assertNull(effective);
        // 编排层不得释放原报文；入站框架负责在 onNext 返回后释放
        assertEquals(1, original.payload().refCnt());
        original.payload().release();
        assertEquals(0, original.payload().refCnt());
    }

    @Test
    void tooLongFrameMapsToPacketTooLarge() {
        byte tooLarge = MqttReasonCodes.Disconnect.PACKET_TOO_LARGE.byteValue();
        byte malformed = MqttReasonCodes.Disconnect.MALFORMED_PACKET.byteValue();

        assertTrue(MqttReceiveContext.isTooLongFrame(new TooLongFrameException("too large")));
        assertFalse(MqttReceiveContext.isTooLongFrame(new IllegalArgumentException("bad")));
        assertEquals(tooLarge, MqttReceiveContext.decodeFailureReason(new TooLongFrameException("too large")));
        assertEquals(malformed, MqttReceiveContext.decodeFailureReason(new IllegalArgumentException("bad")));
        assertEquals("packet_too_large",
                MqttReceiveContext.decodeFailureMetric(new TooLongFrameException("too large")));
        assertEquals("malformed_packet",
                MqttReceiveContext.decodeFailureMetric(new IllegalArgumentException("bad")));
    }

    @Test
    void decodeFailureHelpersInspectWrappedAndNullCauses() {
        Throwable wrapped = new IllegalStateException("wrap", new TooLongFrameException("large"));
        assertTrue(MqttReceiveContext.isTooLongFrame(wrapped));
        assertEquals(MqttReasonCodes.Disconnect.PACKET_TOO_LARGE.byteValue(),
                MqttReceiveContext.decodeFailureReason(wrapped));
        assertEquals("packet_too_large", MqttReceiveContext.decodeFailureMetric(wrapped));

        assertFalse(MqttReceiveContext.isTooLongFrame(null));
        assertEquals(MqttReasonCodes.Disconnect.MALFORMED_PACKET.byteValue(),
                MqttReceiveContext.decodeFailureReason(null));
        assertEquals("malformed_packet", MqttReceiveContext.decodeFailureMetric(null));
    }

    @Test
    void handleDecodedClosesV5WithProtocolDisconnect() {
        RecordingConnection connection = new RecordingConnection();
        connection.currentSession().setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());

        assertFalse(MqttReceiveContext.handleDecoded(connection,
                failedMessage(new TooLongFrameException("large")), new MqttConfiguration()));
        assertFalse(connection.closed);
        assertEquals(MqttReasonCodes.Disconnect.PACKET_TOO_LARGE.byteValue(),
                connection.disconnectReason);

        assertFalse(MqttReceiveContext.handleDecoded(connection,
                failedMessage(new IllegalArgumentException("bad")), new MqttConfiguration()));
        assertFalse(connection.closed);
        assertEquals(MqttReasonCodes.Disconnect.MALFORMED_PACKET.byteValue(),
                connection.disconnectReason);
    }

    @Test
    void handleDecodedCarriesReasonStringDiagnostics() {
        RecordingConnection connection = new RecordingConnection();
        connection.currentSession().setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());

        assertFalse(MqttReceiveContext.handleDecoded(connection,
                failedMessage(new TooLongFrameException("large")), new MqttConfiguration()));

        assertNotNull(connection.disconnectProperties);
        assertEquals("Packet too large", ((MqttProperties.StringProperty)
                connection.disconnectProperties.getProperty(REASON_STRING.value())).value());
    }

    @Test
    void handleDecodedWithoutFixedHeaderStillClosesConnection() {
        RecordingConnection connection = new RecordingConnection();
        connection.currentSession().setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        MqttMessage malformed = new MqttMessage(null, null, null,
                DecoderResult.failure(new IllegalArgumentException("bad fixed header")));

        assertDoesNotThrow(() -> assertFalse(MqttReceiveContext.handleDecoded(
                connection, malformed, new MqttConfiguration())));
        assertEquals(MqttReasonCodes.Disconnect.MALFORMED_PACKET.byteValue(),
                connection.disconnectReason);
    }

    @Test
    void handleDecodedClosesV3WithoutProtocolDisconnect() {
        RecordingConnection connection = new RecordingConnection();

        assertFalse(MqttReceiveContext.handleDecoded(connection,
                failedMessage(new TooLongFrameException("large")), new MqttConfiguration()));
        assertTrue(connection.closed);
        assertEquals((byte) 0, connection.disconnectReason);
    }

    @Test
    void v5SessionIsDetectedForProtocolDisconnect() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertFalse(MqttReceiveContext.isV5(connection));

        connection.currentSession().setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        assertTrue(MqttReceiveContext.isV5(connection));
    }

    private static MqttMessage failedMessage(Throwable cause) {
        return new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PINGREQ, false, MqttQoS.AT_MOST_ONCE, false, 0),
                null, null, DecoderResult.failure(cause));
    }

    private static final class RecordingConnection extends MqttConnection {

        private final MqttSession session = new MqttSession();
        private boolean closed;
        private byte disconnectReason;
        private MqttProperties disconnectProperties;

        private RecordingConnection() {
            super(null, null);
        }

        @Override
        public MqttSession currentSession() {
            return session;
        }

        @Override
        public boolean isV5() {
            return session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel();
        }

        @Override
        public void close() {
            closed = true;
        }

        @Override
        public void closeWithDisconnect(byte reasonCode, MqttProperties properties) {
            disconnectReason = reasonCode;
            disconnectProperties = properties;
        }
    }

    private static MqttConnection onlineV5Connection() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 4, null, true, false),
                0, 10, 0);
        return connection;
    }

    private static MqttProperties alias(int value) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), value));
        return properties;
    }

    private static MqttPublishMessage publish(String topic, MqttProperties properties) {
        return new MqttPublishMessage(
                new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_MOST_ONCE, false, 0),
                new MqttPublishVariableHeader(topic, 0, properties),
                Unpooled.wrappedBuffer(new byte[]{9}));
    }

}
