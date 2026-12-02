package plus.jmqx.broker.mqtt.channel;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttConnectionStateTest {

    @Test
    void attachAndSupersedeGuard() {
        MqttConnection connection = new MqttConnection(null, null);
        MqttSession placeholder = MqttSession.placeholder(connection, null);
        connection.attach(placeholder);

        assertSame(placeholder, connection.currentSession());
        assertTrue(connection.isCurrent(placeholder));

        connection.markSuperseded();
        assertFalse(connection.isCurrent(placeholder));
    }

    @Test
    void reconnectGenerationIncreases() {
        MqttConnection first = new MqttConnection(null, null);
        MqttSession session = MqttSession.placeholder(first, null);
        first.attach(session);
        long generation = session.getGeneration();

        MqttConnection second = new MqttConnection(null, null);
        second.attach(session);
        assertTrue(session.getGeneration() > generation);
        assertSame(second, session.getMqttConnection());
    }
}
