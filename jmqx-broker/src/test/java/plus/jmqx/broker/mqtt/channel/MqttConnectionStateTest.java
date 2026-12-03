package plus.jmqx.broker.mqtt.channel;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessageType;
import org.junit.jupiter.api.Test;
import reactor.netty.Connection;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

    @Test
    void oldConnectionIsNotCurrentAfterReattach() {
        MqttConnection first = new MqttConnection(null, null);
        MqttSession session = MqttSession.placeholder(first, null);
        first.attach(session);

        MqttConnection second = new MqttConnection(null, null);
        second.attach(session);

        assertFalse(first.isCurrent(session));
        assertTrue(second.isCurrent(session));
    }

    @Test
    void generateIdSurvivesConnectionStateClear() {
        MqttConnection connection = new MqttConnection(null, null);
        MqttSession session = MqttSession.placeholder(connection, null);
        connection.attach(session);
        long before = session.generateId(MqttMessageType.PUBLISH, 7);

        session.clearConnectionState();
        long after = session.generateId(MqttMessageType.PUBLISH, 7);

        assertEquals(before, after);
    }

    @Test
    void explicitCloseInvokesRegisteredCallbacks() throws InterruptedException {
        EmbeddedChannel channel = new EmbeddedChannel();
        Connection nettyConnection = Connection.from(channel);
        try {
            MqttConnection mqttConnection = new MqttConnection(nettyConnection, null);
            MqttSession session = MqttSession.placeholder(mqttConnection, null);
            mqttConnection.attach(session);

            CountDownLatch closed = new CountDownLatch(1);
            session.registryClose(s -> closed.countDown());

            session.close();

            assertTrue(closed.await(5, TimeUnit.SECONDS));
        } finally {
            nettyConnection.dispose();
            channel.finishAndReleaseAll();
        }
    }

}
