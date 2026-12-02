package plus.jmqx.broker.mqtt;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.SessionStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class MqttSessionConfigTest {

    @Test
    void sessionLifecycleDefaults() {
        MqttConfiguration config = new MqttConfiguration();
        assertEquals(1000L, config.getSessionExpirySweepIntervalMillis());
        assertEquals(10000, config.getMaxExpiryTasksPerTick());
        assertEquals(0L, config.getMaxSessionExpiryInterval());
        assertEquals(0L, config.getV3SessionExpirySeconds());
        assertEquals("jmqx-", config.getAssignedClientIdPrefix());
    }

    @Test
    void destroyedStatusExists() {
        assertNotNull(SessionStatus.valueOf("DESTROYED"));
    }
}
