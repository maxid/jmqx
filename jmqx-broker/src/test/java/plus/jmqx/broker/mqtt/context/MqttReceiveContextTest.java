package plus.jmqx.broker.mqtt.context;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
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

        MqttMessage effective = MqttReceiveContext.resolveInboundAlias(connection, session, original);
        try {
            assertNotNull(effective);
            assertNotSame(original, effective);
            MqttPublishMessage rewritten = (MqttPublishMessage) effective;
            assertEquals("alias/orchestrated", rewritten.variableHeader().topicName());
            // retainedDuplicate 共享引用计数；orchestration 只释放原消息那一份，生效消息仍持有 1
            assertEquals(1, original.payload().refCnt());
            assertEquals(1, rewritten.payload().refCnt());
            assertEquals(1, rewritten.payload().readableBytes());
            assertEquals((byte) 9, rewritten.payload().getByte(0));
        } finally {
            MessageUtils.safeRelease(effective);
        }
    }

    @Test
    void resolveInboundAliasReleasesOriginalOnProtocolError() {
        MqttConnection connection = onlineV5Connection();
        MqttSession session = connection.currentSession();
        // 空 topic + 未登记的合法别名 -> PROTOCOL_ERROR
        MqttPublishMessage original = publish("", alias(3));

        MqttMessage effective = MqttReceiveContext.resolveInboundAlias(connection, session, original);

        assertNull(effective);
        assertEquals(0, original.payload().refCnt());
    }

    @Test
    void tooLongFrameMapsToPacketTooLarge() {
        assertTrue(MqttReceiveContext.isTooLongFrame(new io.netty.handler.codec.TooLongFrameException("too large")));
        assertFalse(MqttReceiveContext.isTooLongFrame(new IllegalArgumentException("bad")));
        assertEquals((byte) 0x95, MqttReceiveContext.decodeFailureReason(
                new io.netty.handler.codec.TooLongFrameException("too large")));
        assertEquals((byte) 0x81, MqttReceiveContext.decodeFailureReason(
                new IllegalArgumentException("bad")));
    }

    @Test
    void v5SessionIsDetectedForProtocolDisconnect() {
        plus.jmqx.broker.mqtt.channel.MqttConnection connection =
                plus.jmqx.broker.mqtt.channel.MqttConnection.init(null, null);
        assertFalse(MqttReceiveContext.isV5(connection));

        connection.currentSession().setProtocolVersion(
                io.netty.handler.codec.mqtt.MqttVersion.MQTT_5.protocolLevel());
        assertTrue(MqttReceiveContext.isV5(connection));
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
