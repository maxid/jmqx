package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.auth.enhanced.ScramCredentials;
import plus.jmqx.broker.auth.enhanced.impl.InMemoryScramCredentialStore;
import plus.jmqx.broker.auth.enhanced.impl.ScramSha256AuthProvider;
import plus.jmqx.broker.config.ConnectMode;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.support.RawMqttClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(120)
class Mqtt5EnhancedAuthTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final String USER = "user";
    private static final String PASSWORD = "pencil";
    private static final byte[] SALT = java.util.Base64.getDecoder()
            .decode("W22ZaJ0SNY7soEsUEjb6gQ==");

    private static int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static MqttConfiguration config(int port) {
        MqttConfiguration config = new MqttConfiguration();
        config.setSslEnable(false);
        config.setWiretap(false);
        config.setPort(port);
        config.setSecurePort(-1);
        config.setWebsocketPort(-1);
        config.setWebsocketSecurePort(-1);
        config.getClusterConfig().setNamespace("jmqx-auth-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config,
                                   List<EnhancedAuthProvider> providers) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config, null, null, null, providers);
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static MqttProperties authProperties(String method, byte[] data) {
        MqttProperties properties = new MqttProperties();
        if (method != null) {
            properties.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), method));
        }
        if (data != null) {
            properties.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), data));
        }
        return properties;
    }

    private static String authData(MqttMessage message) {
        MqttReasonCodeAndPropertiesVariableHeader header =
                (MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader();
        Object value = header.properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value()).value();
        return ScramTestClient.utf8((byte[]) value);
    }

    private static byte reason(MqttMessage message) {
        return ((MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader()).reasonCode();
    }

    private static void scramConnect(RawMqttClient client, String clientId) {
        String clientFirst = ScramTestClient.clientFirst(USER, "nonce-" + UUID.randomUUID());
        client.open();
        client.sendConnect(MqttVersion.MQTT_5, clientId, USER, true, 0, null,
                authProperties(ScramSha256AuthProvider.METHOD,
                        clientFirst.getBytes(StandardCharsets.UTF_8)));
        MqttMessage serverFirstMessage = client.awaitAuth(TIMEOUT);
        assertNotNull(serverFirstMessage);
        assertEquals((byte) 0x18, reason(serverFirstMessage));
        String serverFirst = authData(serverFirstMessage);
        String clientFinal = ScramTestClient.clientFinal(clientFirst, serverFirst,
                PASSWORD, SALT, 4096);
        client.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                clientFinal.getBytes(StandardCharsets.UTF_8)));
        MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
        assertNotNull(ack);
        assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED, ack.variableHeader().connectReturnCode());
        assertEquals(ScramSha256AuthProvider.METHOD, ack.variableHeader().properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value()).value());
        byte[] serverFinal = (byte[]) ack.variableHeader().properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value()).value();
        assertNotNull(serverFinal);
        assertTrue(serverFinal.length > 0);
        // 校验服务端签名，证明完整 SCRAM 交换而非仅 CONNACK 成功
        assertEquals(ScramTestClient.serverSignature(clientFirst, serverFirst, PASSWORD, SALT, 4096),
                ScramTestClient.attribute(ScramTestClient.utf8(serverFinal), "v"));
    }

    private static Bootstrap scramBootstrap(MqttConfiguration config) throws Exception {
        InMemoryScramCredentialStore store = new InMemoryScramCredentialStore();
        store.put(USER, ScramCredentials.fromPassword(USER, PASSWORD, SALT, 4096));
        return start(config, List.of(new ScramSha256AuthProvider(store)));
    }

    private static Bootstrap scramBootstrap(int port) throws Exception {
        return scramBootstrap(config(port));
    }

    private static ReceiveContext<?> context(MqttConfiguration config) {
        return NamespaceContextHolder.get(config.getClusterConfig().getNamespace(),
                config.getClusterConfig().getNode()).getContext();
    }

    @Test
    void scramFullHandshakeSucceeds() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap bootstrap = scramBootstrap(config);
        try (RawMqttClient client = new RawMqttClient(port)) {
            scramConnect(client, "scram-client");
            client.ping();
            assertNotNull(context(config).getSessionRegistry().get("scram-client"));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void wrongPasswordReturnsNotAuthorized() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            String clientFirst = ScramTestClient.clientFirst(USER, "nonce-wrong");
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "c1", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            clientFirst.getBytes(StandardCharsets.UTF_8)));
            MqttMessage serverFirstMessage = client.awaitAuth(TIMEOUT);
            assertNotNull(serverFirstMessage);
            client.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                    ScramTestClient.clientFinal(clientFirst, authData(serverFirstMessage),
                            "wrong", SALT, 4096).getBytes(StandardCharsets.UTF_8)));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().connectReturnCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void failedAuthenticationDoesNotCreateSession() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap bootstrap = scramBootstrap(config);
        try (RawMqttClient client = new RawMqttClient(port)) {
            String clientFirst = ScramTestClient.clientFirst(USER, "nonce-no-session");
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "not-created", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            clientFirst.getBytes(StandardCharsets.UTF_8)));
            MqttMessage serverFirstMessage = client.awaitAuth(TIMEOUT);
            assertNotNull(serverFirstMessage);
            client.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                    ScramTestClient.clientFinal(clientFirst, authData(serverFirstMessage),
                            "wrong", SALT, 4096).getBytes(StandardCharsets.UTF_8)));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().connectReturnCode());
            assertNull(context(config).getSessionRegistry().get("not-created"));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void malformedAuthenticationDataReturnsMalformedPacket() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            // 合法 MQTT 属性、非法 SCRAM client-first（缺 gs2 头/逗号），provider 返回 0x81
            client.sendConnect(MqttVersion.MQTT_5, "bad", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            "not-a-scram-client-first".getBytes(StandardCharsets.UTF_8)));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_MALFORMED_PACKET,
                    ack.variableHeader().connectReturnCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void unknownMethodReturnsBadAuthenticationMethod() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = start(config(port), List.of());
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "c1", null, true, 0, null,
                    authProperties("UNKNOWN", new byte[]{1}));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_AUTHENTICATION_METHOD,
                    ack.variableHeader().connectReturnCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void dataWithoutMethodReturnsProtocolError() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = start(config(port), List.of());
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "c1", null, true, 0, null,
                    authProperties(null, new byte[]{1}));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                    ack.variableHeader().connectReturnCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void reauthenticationSucceeds() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            scramConnect(client, "reauth");
            String reauthFirst = ScramTestClient.clientFirst(USER, "reauth-2");
            client.sendAuth((byte) 0x19, authProperties(ScramSha256AuthProvider.METHOD,
                    reauthFirst.getBytes(StandardCharsets.UTF_8)));
            MqttMessage serverFirst = client.awaitAuth(TIMEOUT);
            assertNotNull(serverFirst);
            assertEquals((byte) 0x18, reason(serverFirst));
            client.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                    ScramTestClient.clientFinal(reauthFirst, authData(serverFirst),
                            PASSWORD, SALT, 4096).getBytes(StandardCharsets.UTF_8)));
            MqttMessage success = client.awaitAuth(TIMEOUT);
            assertNotNull(success);
            assertEquals((byte) 0x00, reason(success));
            client.ping();
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void nonAuthDuringReauthDisconnectsWithProtocolError() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            scramConnect(client, "strict-1");
            String reauthFirst = ScramTestClient.clientFirst(USER, "strict-nonce");
            client.sendAuth((byte) 0x19, authProperties(ScramSha256AuthProvider.METHOD,
                    reauthFirst.getBytes(StandardCharsets.UTF_8)));
            assertNotNull(client.awaitAuth(TIMEOUT));
            client.write(MqttMessageBuilder.pingMessage());
            MqttMessage disconnect = client.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.DISCONNECT, TIMEOUT);
            assertNotNull(disconnect);
            assertEquals((byte) 0x82, reason(disconnect));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void nonAuthDuringConnectAuthRejectsConnAckWithProtocolError() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            String clientFirst = ScramTestClient.clientFirst(USER, "guard-nonce");
            client.sendConnect(MqttVersion.MQTT_5, "guard", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            clientFirst.getBytes(StandardCharsets.UTF_8)));
            assertNotNull(client.awaitAuth(TIMEOUT));
            client.write(MqttMessageBuilder.pingMessage());
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                    ack.variableHeader().connectReturnCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void invalidAuthReasonDuringConnectAuthRejectsConnAck() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            String clientFirst = ScramTestClient.clientFirst(USER, "guard-auth-reason");
            client.sendConnect(MqttVersion.MQTT_5, "guard-auth-reason", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            clientFirst.getBytes(StandardCharsets.UTF_8)));
            assertNotNull(client.awaitAuth(TIMEOUT));
            client.sendAuth((byte) 0x19, authProperties(ScramSha256AuthProvider.METHOD,
                    clientFirst.getBytes(StandardCharsets.UTF_8)));

            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                    ack.variableHeader().connectReturnCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void serverAuthPacketHonorsClientMaximumPacketSize() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            String clientFirst = ScramTestClient.clientFirst(USER, "small-auth-packet");
            MqttProperties properties = authProperties(ScramSha256AuthProvider.METHOD,
                    clientFirst.getBytes(StandardCharsets.UTF_8));
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value(), 16));
            client.sendConnect(MqttVersion.MQTT_5, "small-auth-packet", USER, true, 0, null, properties);

            assertNull(client.awaitAuth(Duration.ofMillis(500)));
            assertNull(client.awaitConnAck(Duration.ofMillis(500)));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void methodMismatchDuringReauthDisconnectsWithProtocolError() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            scramConnect(client, "strict-2");
            client.sendAuth((byte) 0x19, authProperties("OTHER",
                    ScramTestClient.clientFirst(USER, "mismatch")
                            .getBytes(StandardCharsets.UTF_8)));
            MqttMessage disconnect = client.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.DISCONNECT, TIMEOUT);
            assertNotNull(disconnect);
            assertEquals((byte) 0x82, reason(disconnect));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void failedEnhancedAuthDoesNotKickOnlineSession() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        config.setConnectMode(ConnectMode.KICK);
        config.setNotKickSeconds(0);
        Bootstrap bootstrap = scramBootstrap(config);
        try (RawMqttClient oldClient = new RawMqttClient(port);
             RawMqttClient newClient = new RawMqttClient(port)) {
            scramConnect(oldClient, "dup");
            String clientFirst = ScramTestClient.clientFirst(USER, "dup-nonce");
            newClient.open();
            newClient.sendConnect(MqttVersion.MQTT_5, "dup", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            clientFirst.getBytes(StandardCharsets.UTF_8)));
            MqttMessage serverFirst = newClient.awaitAuth(TIMEOUT);
            assertNotNull(serverFirst);
            newClient.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                    ScramTestClient.clientFinal(clientFirst, authData(serverFirst),
                            "wrong", SALT, 4096).getBytes(StandardCharsets.UTF_8)));
            MqttConnAckMessage ack = newClient.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().connectReturnCode());
            // 旧连接与旧会话不受影响：认证失败发生在会话建立之前
            oldClient.ping();
            assertNotNull(context(config).getSessionRegistry().get("dup"));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void authTimeoutReturnsNotAuthorized() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        config.setEnhancedAuthTimeoutSeconds(1L);
        Bootstrap bootstrap = start(config,
                List.of(new ScramSha256AuthProvider(username -> null)));
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            // 未知用户使用假 verifier，服务端会回 AUTH 0x18；之后不响应，触发超时
            client.sendConnect(MqttVersion.MQTT_5, "timeout", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            ScramTestClient.clientFirst(USER, "timeout-nonce")
                                    .getBytes(StandardCharsets.UTF_8)));
            assertNotNull(client.awaitAuth(TIMEOUT));
            MqttConnAckMessage ack = client.awaitConnAck(Duration.ofSeconds(5));
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().connectReturnCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void maxRoundsReturnsNotAuthorized() throws Exception {
        EnhancedAuthProvider loop = new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "LOOP";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.cont(new byte[]{1});
            }
        };
        int port = randomPort();
        MqttConfiguration config = config(port);
        config.setEnhancedAuthMaxRounds(2);
        Bootstrap bootstrap = start(config, List.of(loop));
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "loop", USER, true, 0, null,
                    authProperties("LOOP", new byte[]{1}));
            for (int i = 0; i < 2; i++) {
                assertNotNull(client.awaitAuth(TIMEOUT));
                client.sendAuth((byte) 0x18, authProperties("LOOP", new byte[]{1}));
            }
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().connectReturnCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void v5WithoutMethodStillUsesPasswordAuth() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = start(config(port), List.of());
        try (RawMqttClient client = new RawMqttClient(port)) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "plain", true, 0, null);
            assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED,
                    ack.variableHeader().connectReturnCode());
            client.ping();
        } finally {
            bootstrap.shutdown();
        }
    }
}
