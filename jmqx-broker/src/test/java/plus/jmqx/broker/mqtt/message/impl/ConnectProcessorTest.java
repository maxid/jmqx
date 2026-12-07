package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectPayload;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.session.ConnectRequest;
import plus.jmqx.broker.mqtt.session.ConnectResult;
import plus.jmqx.broker.mqtt.session.DefaultSessionManager;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MqttPacketSize;

import java.lang.reflect.Method;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
    void connAckGuardAppliesOnlyToV5WithDeclaredLimit() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, null, ServerCapabilities.defaults());
        int size = MqttPacketSize.connAckSize(ack, MqttVersion.MQTT_5.protocolLevel());

        // v3 不检查；v5 未声明上限（0）不检查；恰好等于上限可通过；小于上限拒绝
        assertFalse(ConnectProcessor.connAckExceedsLimit(
                MqttVersion.MQTT_3_1_1.protocolLevel(), ack, size - 1));
        assertFalse(ConnectProcessor.connAckExceedsLimit(
                MqttVersion.MQTT_5.protocolLevel(), ack, 0));
        assertFalse(ConnectProcessor.connAckExceedsLimit(
                MqttVersion.MQTT_5.protocolLevel(), ack, size));
        assertTrue(ConnectProcessor.connAckExceedsLimit(
                MqttVersion.MQTT_5.protocolLevel(), ack, size - 1));
    }

    @Test
    void connAckGuardFailsClosedWhenSizeCannotBeComputed() {
        MqttProperties extras = new MqttProperties();
        extras.add(new MqttProperties.IntegerProperty(0x7F, 1));
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, extras, ServerCapabilities.defaults());

        assertTrue(ConnectProcessor.connAckExceedsLimit(
                MqttVersion.MQTT_5.protocolLevel(), ack, 1024));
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

    @Test
    void parseClientPropertiesUsesDefaultsWhenAbsent() {
        ConnectProcessor.ClientProperties properties =
                ConnectProcessor.ClientProperties.parse(connectHeader(60, MqttProperties.NO_PROPERTIES));

        assertNotNull(properties);
        assertEquals(0, properties.maximumPacketSize());
        assertEquals(65535, properties.receiveMaximum());
        assertEquals(0, properties.topicAliasMaximum());
        assertTrue(properties.requestProblemInformation());
        assertFalse(properties.requestResponseInformation());
    }

    @Test
    void parseClientPropertiesReadsAllV5Values() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value(), 1024));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM.value(), 10));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM.value(), 4));

        ConnectProcessor.ClientProperties parsed =
                ConnectProcessor.ClientProperties.parse(connectHeader(60, properties));

        assertNotNull(parsed);
        assertEquals(1024, parsed.maximumPacketSize());
        assertEquals(10, parsed.receiveMaximum());
        assertEquals(4, parsed.topicAliasMaximum());
    }

    @Test
    void parseClientPropertiesRejectsZeroReceiveMaximumAndZeroPacketSize() {
        MqttProperties receive = new MqttProperties();
        receive.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM.value(), 0));
        assertNull(ConnectProcessor.ClientProperties.parse(connectHeader(60, receive)));

        MqttProperties packet = new MqttProperties();
        packet.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value(), 0));
        assertNull(ConnectProcessor.ClientProperties.parse(connectHeader(60, packet)));
    }

    @Test
    void parseClientPropertiesClampsMaximumPacketSizeToProtocolMaximum() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value(), 300000000));

        ConnectProcessor.ClientProperties parsed =
                ConnectProcessor.ClientProperties.parse(connectHeader(60, properties));

        assertNotNull(parsed);
        assertEquals(268435455, parsed.maximumPacketSize());
    }

    @Test
    void parsesRequestInformationFlags() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION.value(), 0));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION.value(), 1));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        ConnectProcessor.ClientProperties parsed = ConnectProcessor.ClientProperties.parse(header);

        assertFalse(parsed.requestProblemInformation());
        assertTrue(parsed.requestResponseInformation());
    }

    @Test
    void rejectsInvalidRequestInformationValue() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION.value(), 2));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        assertNull(ConnectProcessor.ClientProperties.parse(header));
    }

    @Test
    void rejectsInvalidResponseInformationValue() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION.value(), 2));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        assertNull(ConnectProcessor.ClientProperties.parse(header));
    }

    @Test
    void parseClientPropertiesReadsAuthenticationMethodAndData() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), "SCRAM-SHA-256"));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), new byte[]{1, 2}));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        ConnectProcessor.ClientProperties parsed = ConnectProcessor.ClientProperties.parse(header);

        assertEquals("SCRAM-SHA-256", parsed.authenticationMethod());
        assertArrayEquals(new byte[]{1, 2}, parsed.authenticationData());
    }

    @Test
    void parseClientPropertiesRejectsEmptyAuthenticationMethod() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), ""));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        assertNull(ConnectProcessor.ClientProperties.parse(header));
    }

    @Test
    void parseClientPropertiesKeepsAuthenticationDataWithoutMethod() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), new byte[]{1}));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        ConnectProcessor.ClientProperties parsed = ConnectProcessor.ClientProperties.parse(header);

        assertNull(parsed.authenticationMethod());
        assertArrayEquals(new byte[]{1}, parsed.authenticationData());
    }

    @Test
    void rejectedV5ConnAckMapsCodeBeforeDiagnostics() {
        MqttConfiguration config = new MqttConfiguration();

        MqttConnAckMessage badCredentials = ConnectProcessor.rejectedConnAck(
                MqttVersion.MQTT_5.protocolLevel(),
                MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, config);
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD,
                badCredentials.variableHeader().connectReturnCode());
        assertNotNull(reasonString(badCredentials));

        MqttConnAckMessage rejectedId = ConnectProcessor.rejectedConnAck(
                MqttVersion.MQTT_5.protocolLevel(),
                MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, config);
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                rejectedId.variableHeader().connectReturnCode());
        assertNotNull(reasonString(rejectedId));

        MqttConnAckMessage protocolError = ConnectProcessor.rejectedConnAck(
                MqttVersion.MQTT_5.protocolLevel(),
                MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR, config);
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                protocolError.variableHeader().connectReturnCode());
        assertNotNull(reasonString(protocolError));
    }

    @Test
    void rejectedV5ConnAckCarriesConfiguredUserProperties() {
        MqttConfiguration config = new MqttConfiguration();
        config.setServerUserProperties(Map.of("vendor", "jmqx"));

        MqttConnAckMessage ack = ConnectProcessor.rejectedConnAck(
                MqttVersion.MQTT_5.protocolLevel(),
                MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE, config);

        MqttProperties properties = ack.variableHeader().properties();
        assertNotNull(reasonString(ack));
        MqttProperties.MqttProperty<?> userProperties = properties.getProperty(
                MqttProperties.MqttPropertyType.USER_PROPERTY.value());
        assertNotNull(userProperties);
        MqttProperties.StringPair pair = ((MqttProperties.UserProperties) userProperties).value().get(0);
        assertEquals("vendor", pair.key);
        assertEquals("jmqx", pair.value);
    }

    @Test
    void rejectedV3ConnAckKeepsV3CodeWithoutDiagnostics() {
        MqttConnAckMessage ack = ConnectProcessor.rejectedConnAck(
                MqttVersion.MQTT_3_1_1.protocolLevel(),
                MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                new MqttConfiguration());

        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                ack.variableHeader().connectReturnCode());
        assertTrue(ack.variableHeader().properties().listAll().isEmpty());
    }

    @Test
    void appliesRequestInformationFlagsToSourceConnection() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertTrue(connection.isRequestProblemInformation());
        assertFalse(connection.isRequestResponseInformation());

        ConnectProcessor.applyRequestInformationFlags(connection,
                new ConnectProcessor.ClientProperties(0, 65535, 0, false, true, null, null));

        assertFalse(connection.isRequestProblemInformation());
        assertTrue(connection.isRequestResponseInformation());
    }

    @Test
    void successConnAckMergesAssignedIdExpiryAndResponseInformation() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = connection.currentSession();
        connection.setRequestResponseInformation(true);
        ConnectResult result = new ConnectResult(session, false, "jmqx-assigned", 30);

        MqttConnAckMessage ack = ConnectProcessor.successConnAck(connection, session, result,
                ServerCapabilities.defaults(), MqttVersion.MQTT_5.protocolLevel(), "resp/info");

        MqttProperties properties = ack.variableHeader().properties();
        assertEquals("jmqx-assigned", ((MqttProperties.StringProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value())).value());
        assertEquals(30, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value())).value());
        assertEquals("resp/info", ((MqttProperties.StringProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.RESPONSE_INFORMATION.value())).value());
    }

    @Test
    void successConnAckOmitsResponseInformationWhenPacketBudgetIsTight() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = connection.currentSession();
        connection.setRequestResponseInformation(true);
        ConnectResult result = new ConnectResult(session, false, "jmqx-assigned", 30);

        MqttConnAckMessage base = ConnectProcessor.successConnAck(connection, session, result,
                ServerCapabilities.defaults(), MqttVersion.MQTT_5.protocolLevel(), null);
        int baseSize = MqttPacketSize.connAckSize(base, MqttVersion.MQTT_5.protocolLevel());
        assertFalse(ConnectProcessor.connAckExceedsLimit(
                MqttVersion.MQTT_5.protocolLevel(), base, baseSize));
        connection.configureFlowControl(ServerCapabilities.defaults(), baseSize, 9, 2);

        MqttConnAckMessage ack = ConnectProcessor.successConnAck(connection, session, result,
                ServerCapabilities.defaults(), MqttVersion.MQTT_5.protocolLevel(), "resp/info");

        assertNull(ack.variableHeader().properties().getProperty(
                MqttProperties.MqttPropertyType.RESPONSE_INFORMATION.value()));
        assertTrue(MqttPacketSize.connAckSize(ack, MqttVersion.MQTT_5.protocolLevel()) <= baseSize);
    }

    @Test
    void effectiveKeepAliveUsesServerOverrideOnlyForMqtt5() {
        MqttConfiguration config = new MqttConfiguration();
        MqttConnectVariableHeader header = connectHeader(60, MqttProperties.NO_PROPERTIES);
        assertEquals(60L, ConnectProcessor.effectiveKeepAlive(config, header,
                MqttVersion.MQTT_5.protocolLevel()));

        config.setServerKeepAliveSeconds(15L);
        assertEquals(15L, ConnectProcessor.effectiveKeepAlive(config, header,
                MqttVersion.MQTT_5.protocolLevel()));
    }

    @Test
    void effectiveKeepAliveIgnoresServerOverrideForMqtt3() {
        MqttConfiguration config = new MqttConfiguration();
        config.setServerKeepAliveSeconds(15L);
        MqttConnectVariableHeader header = connectHeader(60, MqttProperties.NO_PROPERTIES);

        assertEquals(60L, ConnectProcessor.effectiveKeepAlive(config, header,
                MqttVersion.MQTT_3_1_1.protocolLevel()));
    }

    @Test
    void effectiveKeepAliveHandlesV5Normalization() {
        MqttConnectVariableHeader header = connectHeader(60, MqttProperties.NO_PROPERTIES);

        MqttConfiguration zero = new MqttConfiguration();
        zero.setServerKeepAliveSeconds(0L);
        assertEquals(0L, ConnectProcessor.effectiveKeepAlive(zero, header,
                MqttVersion.MQTT_5.protocolLevel()));

        MqttConfiguration negative = new MqttConfiguration();
        negative.setServerKeepAliveSeconds(-5L);
        assertEquals(60L, ConnectProcessor.effectiveKeepAlive(negative, header,
                MqttVersion.MQTT_5.protocolLevel()));

        assertEquals(60L, ConnectProcessor.effectiveKeepAlive((MqttConfiguration) null, header,
                MqttVersion.MQTT_5.protocolLevel()));
    }

    @Test
    void flowControlConfigurationAppliesNegotiatedLimits() {
        MqttConnection connection = MqttConnection.init(null, null);
        ServerCapabilities capabilities = new ServerCapabilities(
                1024, 7, 1, 3, 30L, true, false);

        connection.configureFlowControl(capabilities, 512, 9, 2);

        assertEquals(1, connection.getMaximumQos());
        assertEquals(7, connection.getInboundReceiveMaximum());
        assertEquals(3, connection.getInboundTopicAliasLimit());
        assertEquals(2, connection.getOutboundTopicAliasLimit());
        assertEquals(512, connection.getClientMaximumPacketSize());
        assertEquals(9, connection.getClientReceiveMaximum());
    }

    @Test
    void flowControlConfigurationClampsClientValuesWithDefaults() {
        MqttConnection connection = MqttConnection.init(null, null);

        connection.configureFlowControl(null, -1, 0, -1);

        assertEquals(2, connection.getMaximumQos());
        assertEquals(65535, connection.getInboundReceiveMaximum());
        assertEquals(16, connection.getInboundTopicAliasLimit());
        assertEquals(0, connection.getClientMaximumPacketSize());
        assertEquals(65535, connection.getClientReceiveMaximum());
        assertEquals(0, connection.getOutboundTopicAliasLimit());
    }

    @Test
    void flowControlConfigurationClampsClientValuesToServerCapabilities() {
        MqttConnection connection = MqttConnection.init(null, null);
        ServerCapabilities capabilities = new ServerCapabilities(
                1024, 7, 1, 3, 30L, true, false);

        connection.configureFlowControl(capabilities, 512, 70000, 99);

        assertEquals(65535, connection.getClientReceiveMaximum());
        assertEquals(3, connection.getOutboundTopicAliasLimit());
    }

    @Test
    void offlineReplayUsesSessionOutboundQueue() {
        MqttConfiguration config = new MqttConfiguration();
        config.setSessionExpirySweepIntervalMillis(10L);
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection bound = MqttConnection.init(null, null);
            MqttSession session = manager.connect(bound, new ConnectRequest("offline-queue", null, null,
                    MqttVersion.MQTT_5.protocolLevel(), 60, false, 30, null)).session();
            session.configureOutbound(10, 10);
            messages.saveSessionMessage(SessionMessage.builder()
                    .clientId("offline-queue").topic("t/1").qos(1).body(new byte[]{1}).build());
            messages.saveSessionMessage(SessionMessage.builder()
                    .clientId("offline-queue").topic("t/2").qos(1).body(new byte[]{2}).build());

            ConnectProcessor.sendOfflineMessage(manager, messages, session, bound);

            // 连接不可写时由会话待发队列接管，不再把消息直接丢回离线队列
            assertEquals(2, session.pendingCount());
            assertTrue(messages.getSessionMessage("offline-queue").isEmpty());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void parseWillDistinguishesAbsentAndZeroExpiry() throws Exception {
        Method parseWill = ConnectProcessor.class.getDeclaredMethod(
                "parseWill", MqttConnectVariableHeader.class, MqttConnectPayload.class);
        parseWill.setAccessible(true);
        ConnectProcessor processor = new ConnectProcessor();
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, true, true, 60);

        assertNull(((MqttSession.Will) parseWill.invoke(processor, header, payload(new MqttProperties())))
                .getMessageExpiryInterval());

        MqttProperties zero = new MqttProperties();
        zero.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 0));
        assertEquals(0, ((MqttSession.Will) parseWill.invoke(processor, header, payload(zero)))
                .getMessageExpiryInterval().intValue());

        MqttProperties five = new MqttProperties();
        five.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 5));
        assertEquals(5, ((MqttSession.Will) parseWill.invoke(processor, header, payload(five)))
                .getMessageExpiryInterval().intValue());
    }

    private static String reasonString(MqttConnAckMessage ack) {
        MqttProperties.StringProperty property = (MqttProperties.StringProperty) ack
                .variableHeader().properties()
                .getProperty(MqttProperties.MqttPropertyType.REASON_STRING.value());
        return property == null ? null : property.value();
    }

    private static MqttConnectPayload payload(MqttProperties willProperties) {
        return new MqttConnectPayload("c", willProperties, "w/t", new byte[]{1}, null, null);
    }

    private static MqttConnectVariableHeader connectHeader(int keepAlive, MqttProperties properties) {
        return new MqttConnectVariableHeader("MQTT", MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, keepAlive, properties);
    }

}
