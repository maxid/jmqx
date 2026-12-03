package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicAliasTest {

    private MqttConnection connection;

    @BeforeEach
    void setUp() {
        connection = MqttConnection.init(null, null);
        MqttSession session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 4, null, true, false),
                0, 10, 0);
    }

    @Test
    void aliasWithTopicMapsAndRewritesMessage() {
        MqttPublishMessage original = publish("alias/one", alias(1));
        MqttConnection.InboundPublish result = connection.resolveInboundPublish(original);
        try {
            assertTrue(result.ok());
            assertNotSame(original, result.message());
            assertEquals("alias/one", result.message().variableHeader().topicName());
            assertNull(result.message().variableHeader().properties().getProperty(TOPIC_ALIAS.value()));
        } finally {
            MessageUtils.safeRelease(result.message());
            MessageUtils.safeRelease(original);
        }
    }

    @Test
    void emptyTopicResolvesFromExistingAlias() {
        MqttPublishMessage first = publish("alias/two", alias(1));
        MqttConnection.InboundPublish mapped = connection.resolveInboundPublish(first);
        MessageUtils.safeRelease(mapped.message());
        MessageUtils.safeRelease(first);

        MqttPublishMessage second = publish("", alias(1));
        MqttConnection.InboundPublish resolved = connection.resolveInboundPublish(second);
        try {
            assertTrue(resolved.ok());
            assertEquals("alias/two", resolved.message().variableHeader().topicName());
        } finally {
            MessageUtils.safeRelease(resolved.message());
            MessageUtils.safeRelease(second);
        }
    }

    @Test
    void invalidAndUnknownAliasReturnProtocolErrorCodes() {
        MqttPublishMessage outOfRange = publish("alias/three", alias(5));
        try {
            assertEquals((byte) 0x94, connection.resolveInboundPublish(outOfRange).errorCode());
        } finally {
            MessageUtils.safeRelease(outOfRange);
        }

        MqttPublishMessage unknown = publish("", alias(2));
        try {
            assertEquals((byte) 0x82, connection.resolveInboundPublish(unknown).errorCode());
        } finally {
            MessageUtils.safeRelease(unknown);
        }

        MqttPublishMessage emptyWithoutAlias = publish("", MqttProperties.NO_PROPERTIES);
        try {
            assertEquals((byte) 0x82, connection.resolveInboundPublish(emptyWithoutAlias).errorCode());
        } finally {
            MessageUtils.safeRelease(emptyWithoutAlias);
        }
    }

    @Test
    void zeroAliasIsInvalid() {
        MqttPublishMessage zero = publish("alias/zero", alias(0));
        try {
            assertEquals((byte) 0x94, connection.resolveInboundPublish(zero).errorCode());
        } finally {
            MessageUtils.safeRelease(zero);
        }
    }

    @Test
    void rewritePreservesNonAliasPropertiesAndPayload() {
        MqttProperties properties = alias(1);
        properties.add(new MqttProperties.UserProperty("k", "v"));
        MqttPublishMessage original = publish("alias/keep", properties);
        MqttConnection.InboundPublish result = connection.resolveInboundPublish(original);
        try {
            assertTrue(result.ok());
            MqttProperties rewritten = result.message().variableHeader().properties();
            assertNull(rewritten.getProperty(TOPIC_ALIAS.value()));
            assertEquals("v", MqttPropertiesUtils.getUserProperties(rewritten).get("k"));
            assertEquals(1, result.message().payload().readableBytes());
            assertEquals((byte) 1, result.message().payload().getByte(0));
        } finally {
            MessageUtils.safeRelease(result.message());
            MessageUtils.safeRelease(original);
        }
    }

    @Test
    void rewrittenPayloadSurvivesFrameworkReleaseWhenRetainedForDispatch() {
        MqttPublishMessage original = publish("alias/five", alias(1));
        MqttConnection.InboundPublish result = connection.resolveInboundPublish(original);
        try {
            // duplicate() 不新增引用，生效消息与原始报文共享 refCnt 1
            assertEquals(1, original.payload().refCnt());
            assertEquals(1, result.message().payload().refCnt());
            // HeadIntercept 在 dispatch 时同步 retain，保证跨线程存活
            result.message().payload().retain();
            // 入站框架在 onNext 返回后释放原始报文
            original.payload().release();
            assertEquals(1, result.message().payload().refCnt());
            assertEquals(1, result.message().payload().readableBytes());
            assertEquals((byte) 1, result.message().payload().getByte(0));
        } finally {
            MessageUtils.safeRelease(result.message());
        }
        assertEquals(0, original.payload().refCnt());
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
                Unpooled.wrappedBuffer(new byte[]{1}));
    }
}
