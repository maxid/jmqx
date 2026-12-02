package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultSessionManagerTest {

    private DefaultSessionManager manager(MqttConfiguration config) {
        return new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        });
    }

    private MqttConfiguration config() {
        MqttConfiguration config = new MqttConfiguration();
        config.setSessionExpirySweepIntervalMillis(10L);
        return config;
    }

    private ConnectRequest request(String clientId, boolean cleanStart, long expiry) {
        return new ConnectRequest(clientId, null, null, MqttVersion.MQTT_5.protocolLevel(),
                60, cleanStart, expiry, null);
    }

    @Test
    void newSessionThenResumeKeepsSubscription() {
        MqttConfiguration config = config();
        DefaultSessionManager manager = manager(config);
        MqttConnection first = MqttConnection.init(null, null);

        ConnectResult created = manager.connect(first, request("c1", false, 30));
        assertFalse(created.sessionPresent());
        MqttSession session = created.session();
        session.setStatus(SessionStatus.ONLINE);
        session.getTopics().add(new plus.jmqx.broker.mqtt.topic.SubscribeTopic(
                "t/1", MqttQoS.AT_MOST_ONCE, session));
        manager.detach(first);

        MqttConnection second = MqttConnection.init(null, null);
        ConnectResult resumed = manager.connect(second, request("c1", false, 30));
        assertTrue(resumed.sessionPresent());
        assertSame(session, resumed.session());
        assertEquals(1, resumed.session().getTopics().size());
        manager.shutdown();
    }

    @Test
    void cleanStartDestroysOldSession() {
        MqttConfiguration config = config();
        DefaultSessionManager manager = manager(config);
        MqttConnection first = MqttConnection.init(null, null);
        MqttSession old = manager.connect(first, request("c2", false, 30)).session();
        old.setStatus(SessionStatus.ONLINE);

        MqttConnection second = MqttConnection.init(null, null);
        ConnectResult result = manager.connect(second, request("c2", true, 30));
        assertFalse(result.sessionPresent());
        assertFalse(old == result.session());
        assertEquals(SessionStatus.ONLINE, result.session().getStatus());
        manager.shutdown();
    }

    @Test
    void normalDisconnectSchedulesExpiryAndClearsWill() {
        MqttConfiguration config = config();
        DefaultSessionManager manager = manager(config);
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = manager.connect(connection, request("c3", false, 30)).session();
        session.setWill(MqttSession.Will.builder().willTopic("w").willMessage(new byte[]{1}).build());
        session.setStatus(SessionStatus.ONLINE);

        manager.disconnect(session, (byte) 0x00, null);
        assertEquals(SessionStatus.OFFLINE, session.getStatus());
        assertEquals(null, session.getWill());
        manager.shutdown();
    }
}
