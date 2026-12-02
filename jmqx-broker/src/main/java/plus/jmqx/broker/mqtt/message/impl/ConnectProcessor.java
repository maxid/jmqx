package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectPayload;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import plus.jmqx.broker.config.ConnectMode;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.MqttReceiveContext;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.CloseMqttMessage;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectMessage;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.SessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.Event;
import plus.jmqx.broker.mqtt.session.ClientIdResolver;
import plus.jmqx.broker.mqtt.session.ConnectRequest;
import plus.jmqx.broker.mqtt.session.ConnectResult;
import plus.jmqx.broker.mqtt.session.SessionManager;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;
import plus.jmqx.broker.util.TokenBucketRateLimiter;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * CONNECT 消息流程处理
 *
 * @author maxid
 * @since 2025/4/9 16:29
 */
@Slf4j
public class ConnectProcessor extends NamespceMessageProcessor<MqttConnectMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    private static final int MILLI_SECOND_PERIOD = 1_000;

    private volatile TokenBucketRateLimiter rateLimiter;

    static {
        MESSAGE_TYPES.add(MqttMessageType.CONNECT);
    }

    @Override
    public List<MqttMessageType> getMqttMessageTypes() {
        return MESSAGE_TYPES;
    }

    @Override
    public Class<ConnectMessageType> getMessageType() {
        return ConnectMessageType.class;
    }

    @Override
    public void process(MessageWrapper<MqttConnectMessage> wrapper, MqttSession session, ContextView view) {
        MqttConnectMessage message = wrapper.getMessage();
        MqttReceiveContext context = (MqttReceiveContext) view.get(ReceiveContext.class);
        MqttConnectVariableHeader header = message.variableHeader();
        MqttConnectPayload payload = message.payload();
        byte mqttVersion = (byte) header.version();
        // 来源连接贯穿全部续作：拒绝/关闭只作用于本次报文所在连接，绝不读共享会话的当前绑定
        MqttConnection source = sourceConnection(wrapper.getConnection(), session);

        if (!supportedVersion(mqttVersion)) {
            dispatchConnectionLost(session, context, SessionStatus.INIT);
            rejected(source, session, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION);
            return;
        }

        MqttVersion version = MqttVersion.fromProtocolNameAndLevel(header.name(), mqttVersion);
        ClientIdResolver.Result idResult = ClientIdResolver.resolve(payload.clientIdentifier(), version,
                header.isCleanSession(), context.getConfiguration().getAssignedClientIdPrefix(),
                context.getSessionRegistry());
        if (idResult.rejectCode() != null) {
            dispatchConnectionLost(session, context, SessionStatus.INIT);
            rejected(source, session, mqttVersion, idResult.rejectCode());
            return;
        }
        String clientId = idResult.clientId();
        String assignedClientId = idResult.assignedClientId();

        // UNIQUE / KICK 保护期快速拒绝；KICK 的实际接管在鉴权成功后由 SessionManager 执行
        MqttSession existing = context.getSessionRegistry().get(clientId);
        if (existing != null && existing.getStatus() == SessionStatus.ONLINE) {
            ConnectMode mode = context.getConfiguration().getConnectMode();
            long notKickSeconds = context.getConfiguration().getNotKickSeconds() == null
                    ? 0L : context.getConfiguration().getNotKickSeconds();
            boolean withinProtection = mode == ConnectMode.KICK
                    && notKickSeconds > 0
                    && System.currentTimeMillis() - existing.getConnectTime() <= notKickSeconds * 1000L;
            if (mode == ConnectMode.UNIQUE || withinProtection) {
                dispatchConnectionLost(session, context, SessionStatus.INIT);
                rejected(source, session, mqttVersion,
                        MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED);
                return;
            }
        }

        Integer rateLimit = context.getConfiguration().getConnectionRateLimit();
        if (rateLimit != null && rateLimit > 0) {
            if (rateLimiter == null) {
                synchronized (this) {
                    if (rateLimiter == null) {
                        rateLimiter = new TokenBucketRateLimiter(rateLimit);
                    }
                }
            }
            if (!rateLimiter.tryAcquire()) {
                log.warn("connection rate limit ({}/s) exceeded for [{}]", rateLimit, clientId);
                MetricsManagerHolder.get().recordDroppedMessage("rate_limit");
                rejected(source, session, mqttVersion,
                        MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
                return;
            }
        }

        String username = payload.userName();
        byte[] password = payload.passwordInBytes();
        if (!context.getAuthExecutor().requiresOffload()) {
            if (!context.getAuthExecutor().authInline(clientId, username, password)) {
                markAuthFailed(session);
                dispatchConnectionLost(session, context, SessionStatus.AUTH_FAILED);
                rejected(source, session, mqttVersion,
                        MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
                return;
            }
            afterAuthenticated(message, session, source, context, header, payload, clientId, assignedClientId,
                    username, mqttVersion);
            return;
        }
        context.getAuthExecutor().execute(clientId, username, password)
                .thenAccept(passed -> scheduleOnControl(() -> {
                    if (!passed) {
                        markAuthFailed(session);
                        dispatchConnectionLost(session, context, SessionStatus.AUTH_FAILED);
                        rejected(source, session, mqttVersion,
                                MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
                        return;
                    }
                    afterAuthenticated(message, session, source, context, header, payload, clientId,
                            assignedClientId, username, mqttVersion);
                }));
    }

    /**
     * 确定本次 CONNECT 续作的来源连接
     * <p>
     * 优先使用入站 wrapper 记录的连接，避免共享会话被 takeover 后把拒绝/关闭误作用到新连接；
     * 仅在没有 wrapper 连接（自定义 dispatcher）时回退会话当前绑定。
     *
     * @param wrapperConnection wrapper 记录的来源连接（可空）
     * @param session           会话
     * @return 来源连接；均不存在时为 null
     */
    static MqttConnection sourceConnection(MqttConnection wrapperConnection, MqttSession session) {
        return wrapperConnection != null ? wrapperConnection : session.getMqttConnection();
    }

    /**
     * 鉴权失败时仅将 INIT 占位会话标记为 AUTH_FAILED
     * <p>
     * 同 TCP 的第二个 CONNECT 复用已 ONLINE 的共享会话，不能把会话状态改写为 AUTH_FAILED，
     * 否则 onDispose(detach) 会因状态非 ONLINE 提前返回，留下幽灵会话与连接计数泄漏。
     *
     * @param session 鉴权失败时的会话
     */
    static void markAuthFailed(MqttSession session) {
        if (session.getStatus() == SessionStatus.INIT) {
            session.setStatus(SessionStatus.AUTH_FAILED);
        }
    }

    private void afterAuthenticated(MqttConnectMessage message, MqttSession placeholder, MqttConnection source,
                                    MqttReceiveContext context, MqttConnectVariableHeader header,
                                    MqttConnectPayload payload, String clientId, String assignedClientId,
                                    String username, byte mqttVersion) {
        try {
            doAfterAuthenticated(message, placeholder, source, context, header, payload, clientId,
                    assignedClientId, username, mqttVersion);
        } catch (RuntimeException e) {
            log.warn("CONNECT post-auth failed for [{}]: {}", clientId, e.toString());
            log.debug("CONNECT post-auth failure detail for [{}]", clientId, e);
            closeConnection(source, placeholder);
        }
    }

    private void doAfterAuthenticated(MqttConnectMessage message, MqttSession placeholder, MqttConnection source,
                                      MqttReceiveContext context, MqttConnectVariableHeader header,
                                      MqttConnectPayload payload, String clientId, String assignedClientId,
                                      String username, byte mqttVersion) {
        placeholder.disposableClose();

        // 连接准入：新 clientId 才占用连接容量；恢复已有会话（含离线）不重复占位
        SessionRegistry registry = context.getSessionRegistry();
        if (registry.get(clientId) == null
                && registry instanceof DefaultSessionRegistry dsr && !dsr.hasCapacity()) {
            log.warn("max connections reached ({}), rejecting [{}]", dsr.getMaxConnections(), clientId);
            MetricsManagerHolder.get().recordDroppedMessage("max_connections");
            rejected(source, placeholder, mqttVersion, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
            return;
        }

        if (source == null || !source.active()) {
            // 鉴权/排队期间 TCP 已断开，不再注册会话
            return;
        }
        if (header.willQos() < 0 || header.willQos() > 2
                || (!header.isWillFlag() && header.willQos() != 0)) {
            MetricsManagerHolder.get().recordDroppedMessage("malformed_will_qos");
            if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
                rejected(source, placeholder, mqttVersion,
                        MqttConnectReturnCode.CONNECTION_REFUSED_MALFORMED_PACKET);
            } else {
                // v3 无合法的 malformed packet 返回码，直接关闭 TCP
                closeConnection(source, placeholder);
            }
            return;
        }
        MqttSession.Will will = parseWill(header, payload);
        long requestedExpiry = resolveSessionExpiry(header, mqttVersion, context.getConfiguration());
        ConnectRequest request = new ConnectRequest(clientId, assignedClientId, username, mqttVersion,
                header.keepAliveTimeSeconds(), header.isCleanSession(), requestedExpiry, will);
        ConnectResult result;
        try {
            result = context.getSessionManager().connect(source, request);
        } catch (SessionManager.ConnectRejectedException e) {
            MetricsManagerHolder.get().recordDroppedMessage("connect_rejected");
            dispatchConnectionLost(placeholder, context, SessionStatus.INIT);
            rejected(source, placeholder, mqttVersion, rejectionCode(mqttVersion, e.reasonCode()));
            return;
        }
        MqttSession session = result.session();
        // connect 成功即计一次连接；若随后发现 TCP 已关闭，detach 会配对递减（净额 0）
        incrementConnectionsSafely();
        if (source.getConnection() != null && !source.active()) {
            // 鉴权/并发 CONNECT 期间 TCP 已关闭：回滚绑定，避免留下 ONLINE 幽灵会话
            context.getSessionManager().detach(source);
            return;
        }
        if (!source.isCurrent(session)) {
            // 已被 takeover / cleanStart 取代；连接计数由接管方处理，不能重复 detach
            return;
        }

        source.onDispose(c -> context.getSessionManager().detach(c));

        if (source.getConnection() != null && !source.active()) {
            // onDispose 可能已同步执行；detach 的绑定校验保证幂等
            context.getSessionManager().detach(source);
            return;
        }
        if (!source.isCurrent(session)) {
            return;
        }

        MqttConfiguration mqttConfig = context.getConfiguration();
        if (mqttConfig.getMaxInflightQos2() != null && mqttConfig.getMaxInflightQos2() > 0) {
            session.setMaxInflightQos2(mqttConfig.getMaxInflightQos2());
        }

        long idleTimeout = (long) header.keepAliveTimeSeconds() * MILLI_SECOND_PERIOD << 1;
        if (idleTimeout > 0 && source.getConnection() != null) {
            source.getConnection().onReadIdle(idleTimeout, () -> {
                if (source.isCurrent(session)) {
                    // 关闭 TCP，由 onDispose(detach) 统一走 SessionManager.detach：
                    // 此时连接已 dispose，满足 clearConnectionState 的前置条件，且 detach 的绑定校验可防重复
                    source.close();
                }
            });
        }

        if (source.isCurrent(session)) {
            CloseMqttMessage closeMqttMessage = new CloseMqttMessage();
            closeMqttMessage.setClientId(clientId);
            SchedulerTasks.subscribeOnCluster(contextHolder(),
                            context.getClusterRegistry().spreadPublishMessage(new ClusterMessage(closeMqttMessage)))
                    .subscribe();
        }

        if (assignedClientId != null) {
            MetricsManagerHolder.get().recordAssignedClientId();
        }
        if (!source.isCurrent(session)) {
            return;
        }
        context.getEventRegistry().registry(Event.CONNECT, session, message, context);
        context.dispatch(d -> d.onConnect(toConnectMessage(session, header))
                .subscribeOn(contextHolder().getDispatchScheduler())
                .subscribe());
        ok(session, source, context, mqttVersion, result);
    }

    private boolean supportedVersion(byte mqttVersion) {
        return MqttVersion.MQTT_3_1.protocolLevel() == mqttVersion
                || MqttVersion.MQTT_3_1_1.protocolLevel() == mqttVersion
                || MqttVersion.MQTT_5.protocolLevel() == mqttVersion;
    }

    private MqttSession.Will parseWill(MqttConnectVariableHeader header, MqttConnectPayload payload) {
        if (!header.isWillFlag()) {
            return null;
        }
        MqttProperties properties = payload.willProperties();
        return MqttSession.Will.builder()
                .isRetain(header.isWillRetain())
                .willTopic(payload.willTopic())
                .willMessage(payload.willMessageInBytes())
                .mqttQoS(MqttQoS.valueOf(header.willQos()))
                .delaySeconds(Optional.ofNullable(MqttPropertiesUtils.getUnsignedInt(properties,
                        MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL)).orElse(0L))
                .messageExpiryInterval(MqttPropertiesUtils.getInt(properties,
                        MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL, 0))
                .payloadFormat(MqttPropertiesUtils.getByte(properties,
                        MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR))
                .contentType(MqttPropertiesUtils.getString(properties,
                        MqttProperties.MqttPropertyType.CONTENT_TYPE))
                .responseTopic(MqttPropertiesUtils.getString(properties,
                        MqttProperties.MqttPropertyType.RESPONSE_TOPIC))
                .correlationData(MqttPropertiesUtils.getBinary(properties,
                        MqttProperties.MqttPropertyType.CORRELATION_DATA))
                .userProperties(MqttPropertiesUtils.getUserProperties(properties))
                .build();
    }

    private long resolveSessionExpiry(MqttConnectVariableHeader header, byte mqttVersion, MqttConfiguration config) {
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
            Long value = MqttPropertiesUtils.getUnsignedInt(header.properties(),
                    MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL);
            return value == null ? 0L : value;
        }
        if (header.isCleanSession()) {
            return 0L;
        }
        Long configured = config.getV3SessionExpirySeconds();
        return configured != null && configured > 0 ? configured : Long.MAX_VALUE;
    }

    private void ok(MqttSession session, MqttConnection connection, MqttReceiveContext context,
                    byte mqttVersion, ConnectResult result) {
        if (!connection.isCurrent(session)) {
            return;
        }
        MqttProperties extra = null;
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
            String assignedClientId = result.assignedClientId();
            boolean expiryChanged = result.sessionExpiryInterval() != session.getConnectSessionExpiry()
                    && result.sessionExpiryInterval() != Long.MAX_VALUE;
            if (assignedClientId != null || expiryChanged) {
                extra = new MqttProperties();
                if (assignedClientId != null) {
                    extra.add(new MqttProperties.StringProperty(
                            MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value(), assignedClientId));
                }
                if (expiryChanged) {
                    extra.add(new MqttProperties.IntegerProperty(
                            MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(),
                            (int) result.sessionExpiryInterval()));
                }
            }
        }
        // MQTT 3.1 的 CONNACK byte1 bit0 是保留位，不写 sessionPresent
        boolean sessionPresent = result.sessionPresent()
                && mqttVersion != MqttVersion.MQTT_3_1.protocolLevel();
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, mqttVersion, sessionPresent, extra);
        connection.write(ack, false);
        if (!connection.isCurrent(session)) {
            return;
        }
        sendOfflineMessage(context.getMessageRegistry(), context.getSessionRegistry(), session, connection);
    }

    private void sendOfflineMessage(MessageRegistry messageRegistry, SessionRegistry sessionRegistry,
                                    MqttSession session, MqttConnection connection) {
        List<SessionMessage> messages = messageRegistry.getSessionMessage(session.getClientId());
        if (messages == null || messages.isEmpty()) {
            return;
        }
        for (int i = 0; i < messages.size(); i++) {
            if (!connection.isCurrent(session)) {
                // 仅当会话仍是 registry 当前映射时回填未写尾部，避免污染 cleanStart 后的新会话
                if (sessionRegistry.get(session.getClientId()) == session) {
                    for (int j = i; j < messages.size(); j++) {
                        messageRegistry.saveSessionMessage(messages.get(j));
                    }
                }
                return;
            }
            SessionMessage message = messages.get(i);
            connection.write(message.toPublishMessage(session), message.getQos() > 0);
        }
    }

    private void rejected(MqttConnection source, MqttSession session, byte mqttVersion,
                          MqttConnectReturnCode code) {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(code, mqttVersion, false, null);
        if (source != null) {
            // flush 完成后再关闭，避免客户端收不到拒绝 CONNACK
            source.writeAndClose(ack);
            return;
        }
        MqttConnection current = session.getMqttConnection();
        if (current != null) {
            current.writeAndClose(ack);
        } else {
            session.write(ack, false);
            session.close();
        }
    }

    private void closeConnection(MqttConnection source, MqttSession session) {
        if (source != null) {
            source.close();
            return;
        }
        MqttConnection current = session.getMqttConnection();
        if (current != null) {
            current.close();
        } else {
            session.close();
        }
    }

    private void incrementConnectionsSafely() {
        try {
            MetricsManagerHolder.get().incrementConnections();
        } catch (Exception e) {
            log.warn("increment connections metric failed", e);
        }
    }

    static MqttConnectReturnCode rejectionCode(byte mqttVersion, byte reasonCode) {
        if (mqttVersion != MqttVersion.MQTT_5.protocolLevel()) {
            return MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED;
        }
        int code = reasonCode & 0xFF;
        if (code < 0x80) {
            return MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID;
        }
        try {
            return MqttConnectReturnCode.valueOf(reasonCode);
        } catch (IllegalArgumentException e) {
            return MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID;
        }
    }

    private void dispatchConnectionLost(MqttSession session, MqttReceiveContext context, SessionStatus status) {
        context.dispatch(d -> d.onConnectionLost(ConnectionLostMessage.builder()
                        .clientId(session.getClientId())
                        .username(session.getUsername())
                        .status(status)
                        .build())
                .subscribeOn(contextHolder().getDispatchScheduler())
                .subscribe());
    }

    static ConnectMessage toConnectMessage(MqttSession session, MqttConnectVariableHeader header) {
        return ConnectMessage.builder()
                .clientId(session.getClientId())
                .username(session.getUsername())
                .protocolName(header.name())
                .version(header.version())
                .keepAlive(header.keepAliveTimeSeconds())
                .build();
    }
}
