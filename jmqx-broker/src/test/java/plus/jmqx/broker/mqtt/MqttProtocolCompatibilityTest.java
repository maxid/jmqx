package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * MQTT 3.x/5 协议兼容性单元测试
 *
 * @author maxid
 * @since 2026/4/18
 */
class MqttProtocolCompatibilityTest {

    /**
     * 校验 MQTT 3.1 ConnAck 返回码与属性
     */
    @Test
    void connectAckMqtt31KeepsReturnCodeAndNoProperties() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                MqttVersion.MQTT_3_1.protocolLevel()
        );
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, ack.variableHeader().connectReturnCode());
        assertSame(MqttProperties.NO_PROPERTIES, ack.variableHeader().properties());
    }

    /**
     * 校验 MQTT 3.1.1 ConnAck 返回码与属性
     */
    @Test
    void connectAckMqtt311KeepsReturnCodeAndNoProperties() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD,
                MqttVersion.MQTT_3_1_1.protocolLevel()
        );
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, ack.variableHeader().connectReturnCode());
        assertSame(MqttProperties.NO_PROPERTIES, ack.variableHeader().properties());
    }

    /**
     * 校验 MQTT 5 ConnAck 返回码映射与属性填充
     */
    @Test
    @SuppressWarnings("rawtypes")
    void connectAckMqtt5MapsReturnCodesAndSetsProperties() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                MqttVersion.MQTT_5.protocolLevel()
        );
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID, ack.variableHeader().connectReturnCode());

        MqttProperties props = ack.variableHeader().properties();
        assertNotNull(props);
        MqttProperties.MqttProperty retain = props.getProperty(MqttProperties.MqttPropertyType.RETAIN_AVAILABLE.value());
        MqttProperties.MqttProperty shared = props.getProperty(MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE.value());
        assertNotNull(retain);
        assertNotNull(shared);
        assertEquals(1, ((MqttProperties.IntegerProperty) retain).value());
        assertEquals(0, ((MqttProperties.IntegerProperty) shared).value());
    }

    @Test
    void wrapPublishStripsPropertiesForV3Target() {
        io.netty.buffer.ByteBuf payload = io.netty.buffer.Unpooled.wrappedBuffer("x".getBytes());
        io.netty.handler.codec.mqtt.MqttProperties properties = new io.netty.handler.codec.mqtt.MqttProperties();
        properties.add(new io.netty.handler.codec.mqtt.MqttProperties.StringProperty(
                io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "text/plain"));
        io.netty.handler.codec.mqtt.MqttPublishMessage source = outerPublish(properties, payload);

        io.netty.handler.codec.mqtt.MqttPublishMessage v3 =
                plus.jmqx.broker.mqtt.util.MessageUtils.wrapPublishMessage(
                        source, io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, 0,
                        MqttVersion.MQTT_3_1_1.protocolLevel());
        io.netty.handler.codec.mqtt.MqttPublishMessage v5 =
                plus.jmqx.broker.mqtt.util.MessageUtils.wrapPublishMessage(
                        source, io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, 0,
                        MqttVersion.MQTT_5.protocolLevel());

        assertSame(io.netty.handler.codec.mqtt.MqttProperties.NO_PROPERTIES, v3.variableHeader().properties());
        org.junit.jupiter.api.Assertions.assertNotNull(
                v5.variableHeader().properties().getProperty(
                        io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE.value()));
        io.netty.util.ReferenceCountUtil.release(source);
    }

    private static io.netty.handler.codec.mqtt.MqttPublishMessage outerPublish(
            io.netty.handler.codec.mqtt.MqttProperties properties, io.netty.buffer.ByteBuf payload) {
        io.netty.handler.codec.mqtt.MqttFixedHeader fixed = new io.netty.handler.codec.mqtt.MqttFixedHeader(
                io.netty.handler.codec.mqtt.MqttMessageType.PUBLISH, false,
                io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, false, 0);
        io.netty.handler.codec.mqtt.MqttPublishVariableHeader header =
                new io.netty.handler.codec.mqtt.MqttPublishVariableHeader("t", 0, properties);
        return new io.netty.handler.codec.mqtt.MqttPublishMessage(fixed, header, payload);
    }

}
