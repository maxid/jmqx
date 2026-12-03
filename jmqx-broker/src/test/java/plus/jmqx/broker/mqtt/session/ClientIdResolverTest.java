package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class ClientIdResolverTest {

    @Test
    void v5EmptyClientIdWithCleanStartGetsAssignedId() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_5, true,
                "jmqx-", new DefaultSessionRegistry());
        assertNotNull(result.clientId());
        assertEquals(result.clientId(), result.assignedClientId());
        assertNull(result.rejectCode());
    }

    @Test
    void v5EmptyClientIdWithoutCleanStartRejected() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_5, false,
                "jmqx-", new DefaultSessionRegistry());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                result.rejectCode());
    }

    @Test
    void v311EmptyClientIdWithoutCleanSessionRejected() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_3_1_1, false,
                "jmqx-", new DefaultSessionRegistry());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, result.rejectCode());
    }

    @Test
    void v311EmptyClientIdWithCleanSessionGetsInternalId() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_3_1_1, true,
                "jmqx-", new DefaultSessionRegistry());
        assertNotNull(result.clientId());
        assertNull(result.assignedClientId());
        assertNull(result.rejectCode());
    }

    @Test
    void v31EmptyClientIdRejected() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_3_1, true,
                "jmqx-", new DefaultSessionRegistry());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, result.rejectCode());
    }

}
