package plus.jmqx.broker.mqtt.channel;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessageType;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import reactor.netty.Connection;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
    void writeReturnsFalseAfterSessionDetached() {
        MqttConnection connection = MqttConnection.init(null, null);
        connection.detachSession();
        assertFalse(connection.write(MqttMessageBuilder.pongMessage(), false));
    }

    @Test
    void writeReturnsFalseAfterSuperseded() {
        EmbeddedChannel channel = new EmbeddedChannel();
        Connection nettyConnection = Connection.from(channel);
        try {
            MqttConnection connection = MqttConnection.init(nettyConnection, null);
            connection.markSuperseded();

            assertFalse(connection.write(MqttMessageBuilder.pongMessage(), false));
        } finally {
            nettyConnection.dispose();
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void writeReturnsFalseWhenSessionBoundToAnotherConnection() {
        EmbeddedChannel channel = new EmbeddedChannel();
        Connection nettyConnection = Connection.from(channel);
        try {
            // first 拥有真实可写连接，确保返回 false 只可能来自双向绑定守卫
            MqttConnection first = MqttConnection.init(nettyConnection, null);
            MqttSession session = first.currentSession();
            MqttConnection second = MqttConnection.init(null, null);
            second.attach(session);

            assertFalse(first.isCurrent(session));
            assertFalse(first.write(MqttMessageBuilder.pongMessage(), false));
        } finally {
            nettyConnection.dispose();
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void writeKeepsRetryWhenFirstSubmitFails() {
        TimeAckManager ackManager = new TimeAckManager(5, TimeUnit.SECONDS, 512);
        try {
            MqttConnection connection = MqttConnection.init(null, ackManager);
            MqttSession session = connection.currentSession();
            long id = session.generateId(MqttMessageType.PINGRESP, -1);

            assertFalse(connection.write(MqttMessageBuilder.pongMessage(), true));
            // 普通写：首包提交失败仍保留重试，避免背压丢消息
            assertNotNull(ackManager.getAck(id));
        } finally {
            ackManager.stop();
        }
    }

    @Test
    void tryWriteCancelsRetryWhenFirstSubmitFails() {
        TimeAckManager ackManager = new TimeAckManager(5, TimeUnit.SECONDS, 512);
        try {
            MqttConnection connection = MqttConnection.init(null, ackManager);
            MqttSession session = connection.currentSession();
            long id = session.generateId(MqttMessageType.PINGRESP, -1);

            assertFalse(connection.tryWrite(MqttMessageBuilder.pongMessage(), true));
            // 补发写：首包提交失败撤销重试，所有权交回调用方回填
            assertNull(ackManager.getAck(id));
        } finally {
            ackManager.stop();
        }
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
