package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        assertEquals(0, ((MqttProperties.IntegerProperty) properties.getProperty(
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
    void rejectedConnAckDoesNotClaimSession() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED,
                MqttVersion.MQTT_5.protocolLevel(), false, null);
        assertFalse(ack.variableHeader().isSessionPresent());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                ack.variableHeader().connectReturnCode());
    }

}
