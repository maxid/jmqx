package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttUnsubAckMessage;
import io.netty.handler.codec.mqtt.MqttUnsubAckPayload;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttMessageBuilderTest {

    @Test
    void v5ConnAckCarriesSessionPresentAndAssignedId() {
        MqttProperties extra = new MqttProperties();
        extra.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value(), "jmqx-abc"));

        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                MqttVersion.MQTT_5.protocolLevel(), true, extra);

        assertTrue(ack.variableHeader().isSessionPresent());
        MqttProperties properties = ack.variableHeader().properties();
        assertEquals("jmqx-abc", ((MqttProperties.StringProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value())).value());
        assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.RETAIN_AVAILABLE.value())).value());
        assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE.value())).value());
    }

    @Test
    void v3ConnAckCarriesSessionPresentWithoutProperties() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                MqttVersion.MQTT_3_1_1.protocolLevel(), true, null);
        assertTrue(ack.variableHeader().isSessionPresent());
        assertSame(MqttProperties.NO_PROPERTIES, ack.variableHeader().properties());
    }

    @Test
    void v5ConnectReturnCodeMapsV3Rejections() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION,
                MqttMessageBuilder.v5ConnectReturnCode(
                        MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                MqttMessageBuilder.v5ConnectReturnCode(
                        MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE_5,
                MqttMessageBuilder.v5ConnectReturnCode(
                        MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD,
                MqttMessageBuilder.v5ConnectReturnCode(
                        MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                MqttMessageBuilder.v5ConnectReturnCode(
                        MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED));

        // 已是 v5 语义的码原样返回
        assertSame(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                MqttMessageBuilder.v5ConnectReturnCode(
                        MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR));
    }

    @Test
    void rejectedConnAckDoesNotClaimSession() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED,
                MqttVersion.MQTT_5.protocolLevel(), false, null);
        assertFalse(ack.variableHeader().isSessionPresent());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                ack.variableHeader().connectReturnCode());
    }

    @Test
    void v5ConnAckAdvertisesConfiguredCapabilities() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMaximumQos(1);
        config.setReceiveMaximum(10);
        config.setTopicAliasMaximum(4);
        config.setServerKeepAliveSeconds(30L);

        MqttProperties extra = new MqttProperties();
        extra.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value(), "jmqx-caps"));

        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, extra, ServerCapabilities.from(config));

        MqttProperties properties = ack.variableHeader().properties();
        assertEquals(1, intProperty(properties, MqttProperties.MqttPropertyType.MAXIMUM_QOS));
        assertEquals(10, intProperty(properties, MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM));
        assertEquals(4, intProperty(properties, MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM));
        assertEquals(30, intProperty(properties, MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE));
        assertEquals("jmqx-caps", ((MqttProperties.StringProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value())).value());
    }

    @Test
    void rejectedV5ConnAckDoesNotAdvertiseCapabilities() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                MqttVersion.MQTT_5.protocolLevel(), false, null, null);

        assertTrue(ack.variableHeader().properties().listAll().isEmpty());
    }

    @Test
    void v5ConnAckWithCapabilitiesAndNoExtras() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMaximumQos(1);
        config.setReceiveMaximum(10);
        config.setTopicAliasMaximum(4);
        config.setServerKeepAliveSeconds(30L);

        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, null, ServerCapabilities.from(config));

        MqttProperties properties = ack.variableHeader().properties();
        assertEquals(1, intProperty(properties, MqttProperties.MqttPropertyType.MAXIMUM_QOS));
        assertEquals(10, intProperty(properties, MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM));
        assertEquals(4, intProperty(properties, MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM));
        assertEquals(30, intProperty(properties, MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE));
    }

    @Test
    void v5ConnAckWithNullCapabilitiesKeepsExtras() {
        MqttProperties extra = new MqttProperties();
        extra.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value(), "only-extra"));

        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, extra, null);

        MqttProperties properties = ack.variableHeader().properties();
        assertNotNull(properties.getProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value()));
        assertNull(properties.getProperty(MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value()));
    }

    @Test
    void v5ConnAckWithEmptyExtras() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMaximumQos(1);
        config.setReceiveMaximum(10);
        config.setTopicAliasMaximum(4);
        config.setServerKeepAliveSeconds(30L);

        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, new MqttProperties(), ServerCapabilities.from(config));

        MqttProperties properties = ack.variableHeader().properties();
        assertEquals(1, intProperty(properties, MqttProperties.MqttPropertyType.MAXIMUM_QOS));
        assertEquals(10, intProperty(properties, MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM));
        assertEquals(4, intProperty(properties, MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM));
        assertEquals(30, intProperty(properties, MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE));
    }

    @Test
    void v3ConnAckIgnoresCapabilities() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMaximumQos(1);

        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_3_1_1.protocolLevel(),
                false, null, ServerCapabilities.from(config));

        assertSame(MqttProperties.NO_PROPERTIES, ack.variableHeader().properties());
    }

    @Test
    void buildsAcksAndUnsubAckWithProperties() {
        MqttProperties diagnostics = new MqttProperties();
        diagnostics.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.REASON_STRING.value(), "boom"));

        MqttPubAckMessage pubAck = MqttMessageBuilder.publishAckMessage(1, (byte) 0x87, diagnostics);
        assertEquals(0x87, ((MqttPubReplyMessageVariableHeader) pubAck.variableHeader()).reasonCode() & 0xFF);
        assertEquals("boom", ((MqttProperties.StringProperty) ((MqttPubReplyMessageVariableHeader)
                pubAck.variableHeader()).properties().getProperty(
                MqttProperties.MqttPropertyType.REASON_STRING.value())).value());

        MqttUnsubAckMessage unsubAck = MqttMessageBuilder.unsubAckMessage(2,
                List.of(0x00, 0x87), diagnostics);
        MqttUnsubAckPayload payload = (MqttUnsubAckPayload) unsubAck.payload();
        assertEquals(List.of((short) 0x00, (short) 0x87),
                payload.unsubscribeReasonCodes());
        assertEquals("boom", ((MqttProperties.StringProperty) unsubAck
                .idAndPropertiesVariableHeader().properties().getProperty(
                        MqttProperties.MqttPropertyType.REASON_STRING.value())).value());

        MqttPubAckMessage pubRel = MqttMessageBuilder.publishRelMessage(3, (byte) 0x92, diagnostics);
        assertEquals(MqttQoS.AT_LEAST_ONCE, pubRel.fixedHeader().qosLevel());
        assertEquals(0x92, ((MqttPubReplyMessageVariableHeader) pubRel.variableHeader())
                .reasonCode() & 0xFF);

        MqttPubAckMessage pubRec = MqttMessageBuilder.publishRecMessage(4, (byte) 0x97, diagnostics);
        assertEquals(MqttMessageType.PUBREC, pubRec.fixedHeader().messageType());
        assertEquals(0x97, ((MqttPubReplyMessageVariableHeader) pubRec.variableHeader())
                .reasonCode() & 0xFF);

        MqttPubAckMessage pubComp = MqttMessageBuilder.publishCompMessage(5, (byte) 0x92, diagnostics);
        assertEquals(MqttMessageType.PUBCOMP, pubComp.fixedHeader().messageType());
        assertEquals(0x92, ((MqttPubReplyMessageVariableHeader) pubComp.variableHeader())
                .reasonCode() & 0xFF);

        MqttSubAckMessage subAck = MqttMessageBuilder.subAckMessage(6, List.of(0, 1), diagnostics);
        assertEquals("boom", ((MqttProperties.StringProperty) subAck
                .idAndPropertiesVariableHeader().properties().getProperty(
                        MqttProperties.MqttPropertyType.REASON_STRING.value())).value());

        MqttMessage disconnect = MqttMessageBuilder.disconnectMessage((byte) 0x8E, diagnostics);
        MqttReasonCodeAndPropertiesVariableHeader disconnectHeader =
                (MqttReasonCodeAndPropertiesVariableHeader) disconnect.variableHeader();
        assertEquals(0x8E, disconnectHeader.reasonCode() & 0xFF);
        assertEquals("boom", ((MqttProperties.StringProperty) disconnectHeader.properties()
                .getProperty(MqttProperties.MqttPropertyType.REASON_STRING.value())).value());
    }

    @Test
    void authMessageCarriesReasonCodeAndProperties() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), "M"));

        MqttMessage message = MqttMessageBuilder.authMessage((byte) 0x18, properties);

        assertEquals(MqttMessageType.AUTH, message.fixedHeader().messageType());
        MqttReasonCodeAndPropertiesVariableHeader header =
                (MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader();
        assertEquals((byte) 0x18, header.reasonCode());
        assertEquals("M", header.properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value()).value());
    }

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        MqttProperties.MqttProperty<Integer> property = properties.getProperty(type.value());
        assertNotNull(property);
        return ((MqttProperties.IntegerProperty) property).value();
    }

}
