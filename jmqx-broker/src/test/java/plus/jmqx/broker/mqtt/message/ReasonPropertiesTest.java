package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;

import java.util.Map;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REASON_STRING;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.USER_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReasonPropertiesTest {

    private static MqttConfiguration config() {
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        config.setReasonStrings(Map.of(0x87, "denied by policy"));
        config.setServerUserProperties(Map.of("server", "jmqx"));
        return config;
    }

    @Test
    void buildsReasonStringAndUserPropertiesForErrors() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttProperties properties = ReasonProperties.build(connection, MqttVersion.MQTT_5.protocolLevel(),
                0x87, config());

        assertEquals("denied by policy", ((MqttProperties.StringProperty) properties.getProperty(
                REASON_STRING.value())).value());
        assertEquals("jmqx", ((MqttProperties.UserProperty) properties.getProperties(
                USER_PROPERTY.value()).get(0)).value().value);
    }

    @Test
    void suppressesProblemInformationWhenClientRequestsZero() {
        MqttConnection connection = MqttConnection.init(null, null);
        connection.setRequestProblemInformation(false);

        assertTrue(ReasonProperties.build(connection, MqttVersion.MQTT_5.protocolLevel(),
                0x87, config()).listAll().isEmpty());
    }

    @Test
    void successAndV3HaveNoDiagnostics() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertTrue(ReasonProperties.build(connection, MqttVersion.MQTT_5.protocolLevel(),
                0x00, config()).listAll().isEmpty());
        assertTrue(ReasonProperties.build(connection, MqttVersion.MQTT_3_1_1.protocolLevel(),
                0x87, config()).listAll().isEmpty());
    }

    @Test
    void buildAlwaysIgnoresProblemInformationFlag() {
        MqttConnection connection = MqttConnection.init(null, null);
        connection.setRequestProblemInformation(false);

        MqttProperties properties = ReasonProperties.buildAlways(connection,
                MqttVersion.MQTT_5.protocolLevel(), 0x87, config());
        assertEquals("denied by policy", ((MqttProperties.StringProperty) properties.getProperty(
                REASON_STRING.value())).value());
    }
}
