package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.session.ConnectRequest;
import plus.jmqx.broker.mqtt.session.DefaultSessionManager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConnectProcessorTest {

    @Test
    void sourceConnectionPrefersWrapperConnection() {
        MqttConnection bound = MqttConnection.init(null, null);
        MqttSession session = bound.currentSession();
        MqttConnection successor = MqttConnection.init(null, null);
        successor.attach(session);
        MqttConnection wrapper = MqttConnection.init(null, null);

        // wrapper 记录的是本次报文来源连接，优先级高于会话当前绑定（可能已被 takeover）
        assertSame(wrapper, ConnectProcessor.sourceConnection(wrapper, session));
        assertSame(successor, ConnectProcessor.sourceConnection(null, session));
    }

    @Test
    void closeBroadcastRequiresEnabledClusterAndCurrentConnection() {
        MqttConfiguration config = new MqttConfiguration();
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = connection.currentSession();

        assertFalse(ConnectProcessor.shouldBroadcastClose(config, connection, session));

        config.getClusterConfig().setEnabled(true);
        assertTrue(ConnectProcessor.shouldBroadcastClose(config, connection, session));

        connection.markSuperseded();
        assertFalse(ConnectProcessor.shouldBroadcastClose(config, connection, session));
    }

    @Test
    void v3RejectionUsesIdentifierRejected() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                ConnectProcessor.rejectionCode(MqttVersion.MQTT_3_1_1.protocolLevel(), (byte) 0x85));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                ConnectProcessor.rejectionCode(MqttVersion.MQTT_3_1.protocolLevel(), (byte) 0x00));
    }

    @Test
    void v5RejectionKeepsKnownReasonCodes() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                ConnectProcessor.rejectionCode(MqttVersion.MQTT_5.protocolLevel(), (byte) 0x85));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_BUSY,
                ConnectProcessor.rejectionCode(MqttVersion.MQTT_5.protocolLevel(), (byte) 0x89));
    }

    @Test
    void v5RejectionFallsBackForSuccessAndUnknownCodes() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                ConnectProcessor.rejectionCode(MqttVersion.MQTT_5.protocolLevel(), (byte) 0x00));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                ConnectProcessor.rejectionCode(MqttVersion.MQTT_5.protocolLevel(), (byte) 0x7F));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                ConnectProcessor.rejectionCode(MqttVersion.MQTT_5.protocolLevel(), (byte) 0x8B));
    }

    @Test
    void offlineRequeueKeepsAllMessagesWhenConnectionIsNotCurrent() {
        MqttConfiguration config = new MqttConfiguration();
        config.setSessionExpirySweepIntervalMillis(10L);
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection bound = MqttConnection.init(null, null);
            MqttSession session = manager.connect(bound, new ConnectRequest("offline-requeue", null, null,
                    MqttVersion.MQTT_5.protocolLevel(), 60, false, 30, null)).session();
            messages.saveSessionMessage(SessionMessage.builder()
                    .clientId("offline-requeue").topic("t").qos(0).body(new byte[]{1}).build());
            messages.saveSessionMessage(SessionMessage.builder()
                    .clientId("offline-requeue").topic("t").qos(0).body(new byte[]{2}).build());

            // 未绑定该会话的连接：isCurrent 失败，从索引 0 起全部回填
            MqttConnection stale = MqttConnection.init(null, null);
            ConnectProcessor.sendOfflineMessage(manager, messages, session, stale);

            assertEquals(2, messages.getSessionMessage("offline-requeue").size());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void connectionLostMessageUsesCapturedMetadata() {
        ConnectionLostMessage message = ConnectProcessor.connectionLostMessage(
                "captured-client", "captured-user", SessionStatus.AUTH_FAILED);

        assertEquals("captured-client", message.getClientId());
        assertEquals("captured-user", message.getUsername());
        assertEquals(SessionStatus.AUTH_FAILED, message.getStatus());
    }

    @Test
    void authFailureMarksOnlyInitPlaceholder() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession placeholder = connection.currentSession();

        ConnectProcessor.markAuthFailed(placeholder);

        assertEquals(SessionStatus.AUTH_FAILED, placeholder.getStatus());
    }

    @Test
    void authFailureOnSharedOnlineSessionKeepsLifecycle() {
        MqttConfiguration config = new MqttConfiguration();
        config.setSessionExpirySweepIntervalMillis(10L);
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        });
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, new ConnectRequest("dup-auth", null, null,
                    MqttVersion.MQTT_5.protocolLevel(), 60, false, 30, null)).session();

            // 同 TCP 第二个 CONNECT 鉴权失败：wrapper session 是已 ONLINE 的共享会话
            ConnectProcessor.markAuthFailed(session);
            assertEquals(SessionStatus.ONLINE, session.getStatus());

            // TCP 关闭后的 onDispose(detach) 必须能把共享会话转为 OFFLINE 并安排过期
            manager.detach(connection);
            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            assertTrue(session.getExpireAt() > System.currentTimeMillis());
        } finally {
            manager.shutdown();
        }
    }

}
