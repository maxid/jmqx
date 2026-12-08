package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectPayload;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthCompletion;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthCoordinator;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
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
import plus.jmqx.broker.mqtt.message.ReasonProperties;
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
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.session.SessionManager;
import plus.jmqx.broker.mqtt.util.MqttPacketSize;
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
        // 拒绝事件元数据在入口固定，异步续作不再读取可能已被接管改写的共享会话
        String eventClientId = session.getClientId();
        String eventUsername = payload.userName() != null ? payload.userName() : session.getUsername();
        byte mqttVersion = (byte) header.version();
        // 来源连接贯穿全部续作：拒绝/关闭只作用于本次报文所在连接，绝不读共享会话的当前绑定
        MqttConnection source = sourceConnection(wrapper.getConnection(), session);

        if (!supportedVersion(mqttVersion)) {
            dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
            rejected(source, session, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION,
                    context.getConfiguration());
            return;
        }

        ClientProperties clientProperties = mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                ? ClientProperties.parse(header) : ClientProperties.DEFAULT;
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel() && clientProperties == null) {
            MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
            dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
            rejected(source, session, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                    context.getConfiguration());
            return;
        }
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel() && source != null) {
            applyRequestInformationFlags(source, clientProperties);
        }
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                && clientProperties.authenticationData() != null
                && clientProperties.authenticationMethod() == null) {
            MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
            dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
            rejected(source, session, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                    context.getConfiguration());
            return;
        }

        MqttVersion version = MqttVersion.fromProtocolNameAndLevel(header.name(), mqttVersion);
        ClientIdResolver.Result idResult = ClientIdResolver.resolve(payload.clientIdentifier(), version,
                header.isCleanSession(), context.getConfiguration().getAssignedClientIdPrefix(),
                context.getSessionRegistry());
        if (idResult.rejectCode() != null) {
            dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
            rejected(source, session, mqttVersion, idResult.rejectCode(), context.getConfiguration());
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
                dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
                rejected(source, session, mqttVersion,
                        MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                        context.getConfiguration());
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
                        MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE,
                        context.getConfiguration());
                return;
            }
        }

        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                && clientProperties.authenticationMethod() != null) {
            startEnhancedAuth(message, session, source, context, header, payload, clientId,
                    assignedClientId, payload.userName(), eventClientId, eventUsername, mqttVersion,
                    clientProperties);
            return;
        }

        String username = payload.userName();
        byte[] password = payload.passwordInBytes();
        if (!context.getAuthExecutor().requiresOffload()) {
            if (!context.getAuthExecutor().authInline(clientId, username, password)) {
                markAuthFailed(session);
                dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.AUTH_FAILED);
                rejected(source, session, mqttVersion,
                        MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD,
                        context.getConfiguration());
                return;
            }
            afterAuthenticated(message, session, source, context, header, payload, clientId, assignedClientId,
                    username, eventClientId, eventUsername, mqttVersion, null, null);
            return;
        }
        context.getAuthExecutor().execute(clientId, username, password)
                .thenAccept(passed -> scheduleOnControl(() -> {
                    if (!passed) {
                        markAuthFailed(session);
                        dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.AUTH_FAILED);
                        rejected(source, session, mqttVersion,
                                MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD,
                                context.getConfiguration());
                        return;
                    }
                    afterAuthenticated(message, session, source, context, header, payload, clientId,
                            assignedClientId, username, eventClientId, eventUsername, mqttVersion,
                            null, null);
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
     * 将 CONNECT 的请求信息标志写入来源连接
     *
     * @param source     本次 CONNECT 的来源连接
     * @param properties 客户端属性
     */
    static void applyRequestInformationFlags(MqttConnection source, ClientProperties properties) {
        source.setRequestProblemInformation(properties.requestProblemInformation());
        source.setRequestResponseInformation(properties.requestResponseInformation());
        source.setClientMaximumPacketSize(properties.maximumPacketSize());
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

    /**
     * 增强认证失败原因码映射到 CONNACK。
     *
     * @param reasonCode 0x81、0x82 或 0x87
     * @return CONNACK 返回码
     */
    static MqttConnectReturnCode authFailureCode(byte reasonCode) {
        return switch (reasonCode & 0xFF) {
            case 0x81 -> MqttConnectReturnCode.CONNECTION_REFUSED_MALFORMED_PACKET;
            case 0x82 -> MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR;
            default -> MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5;
        };
    }

    /**
     * 启动 CONNECT 增强认证；成功后才进入既有 afterAuthenticated。
     */
    private void startEnhancedAuth(MqttConnectMessage message, MqttSession placeholder,
                                   MqttConnection source, MqttReceiveContext context,
                                   MqttConnectVariableHeader header, MqttConnectPayload payload,
                                   String clientId, String assignedClientId, String username,
                                   String eventClientId, String eventUsername, byte mqttVersion,
                                   ClientProperties clientProperties) {
        String method = clientProperties.authenticationMethod();
        if (source == null || context.getEnhancedAuthRegistry().find(method) == null) {
            // 区分 0x82（无来源连接）与 0x8C（未知方法）；不记录认证数据
            log.warn("enhanced auth rejected: clientId=[{}], method=[{}], reason={}", clientId, method,
                    source == null ? "protocol_error" : "bad_authentication_method");
            MetricsManagerHolder.get().recordDroppedMessage("enhanced_auth_failed");
            MetricsManagerHolder.get().recordEnhancedAuthFailed();
            dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
            rejected(source, placeholder, mqttVersion,
                    source == null
                            ? MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR
                            : MqttConnectReturnCode.CONNECTION_REFUSED_BAD_AUTHENTICATION_METHOD,
                    context.getConfiguration());
            return;
        }
        MetricsManagerHolder.get().recordEnhancedAuthStarted();
        EnhancedAuthCompletion completion = new EnhancedAuthCompletion() {
            @Override
            public void success(byte[] finalData) {
                // 协调器在 EventLoop 回调；会话建立/离线消息发送必须回投控制面
                scheduleOnControl(() -> afterAuthenticated(message, placeholder, source, context,
                        header, payload, clientId, assignedClientId, username, eventClientId,
                        eventUsername, mqttVersion, method, finalData));
            }

            @Override
            public void failure(byte reasonCode) {
                scheduleOnControl(() -> {
                    markAuthFailed(placeholder);
                    dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.AUTH_FAILED);
                    rejected(source, placeholder, mqttVersion, authFailureCode(reasonCode),
                            context.getConfiguration());
                });
            }
        };
        new EnhancedAuthCoordinator(context.getEnhancedAuthRegistry(),
                context.getEnhancedAuthExecutor(), context.getConfiguration())
                .startConnect(source, method, clientProperties.authenticationData(),
                        clientId, username, completion);
    }

    private void afterAuthenticated(MqttConnectMessage message, MqttSession placeholder, MqttConnection source,
                                    MqttReceiveContext context, MqttConnectVariableHeader header,
                                    MqttConnectPayload payload, String clientId, String assignedClientId,
                                    String username, String eventClientId, String eventUsername,
                                    byte mqttVersion, String authMethod, byte[] authData) {
        try {
            doAfterAuthenticated(message, placeholder, source, context, header, payload, clientId,
                    assignedClientId, username, eventClientId, eventUsername, mqttVersion,
                    authMethod, authData);
        } catch (RuntimeException e) {
            log.warn("CONNECT post-auth failed for [{}]: {}", clientId, e.toString());
            log.debug("CONNECT post-auth failure detail for [{}]", clientId, e);
            closeConnection(source, placeholder);
        }
    }

    private void doAfterAuthenticated(MqttConnectMessage message, MqttSession placeholder, MqttConnection source,
                                      MqttReceiveContext context, MqttConnectVariableHeader header,
                                      MqttConnectPayload payload, String clientId, String assignedClientId,
                                      String username, String eventClientId, String eventUsername,
                                      byte mqttVersion, String authMethod, byte[] authData) {
        // 只取消本次报文来源连接的 pre-auth 定时器：共享会话可能已被接管，其当前绑定属于后继连接
        if (source != null) {
            source.cancelDelayClose();
        }

        // 连接准入：新 clientId 才占用连接容量；恢复已有会话（含离线）不重复占位
        SessionRegistry registry = context.getSessionRegistry();
        if (registry.get(clientId) == null
                && registry instanceof DefaultSessionRegistry dsr && !dsr.hasCapacity()) {
            log.warn("max connections reached ({}), rejecting [{}]", dsr.getMaxConnections(), clientId);
            MetricsManagerHolder.get().recordDroppedMessage("max_connections");
            rejected(source, placeholder, mqttVersion, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE,
                    context.getConfiguration());
            return;
        }

        if (source == null || !source.active()) {
            // 鉴权/排队期间 TCP 已断开，不再注册会话
            return;
        }
        ServerCapabilities capabilities = ServerCapabilities.from(context.getConfiguration());
        ClientProperties clientProperties = mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                ? ClientProperties.parse(header) : ClientProperties.DEFAULT;
        if (clientProperties == null) {
            rejected(source, placeholder, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR, context.getConfiguration());
            return;
        }
        if (header.willQos() < 0 || header.willQos() > 2
                || (!header.isWillFlag() && header.willQos() != 0)) {
            MetricsManagerHolder.get().recordDroppedMessage("malformed_will_qos");
            if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
                rejected(source, placeholder, mqttVersion,
                        MqttConnectReturnCode.CONNECTION_REFUSED_MALFORMED_PACKET,
                        context.getConfiguration());
            } else {
                // v3 无合法的 malformed packet 返回码，直接关闭 TCP
                closeConnection(source, placeholder);
            }
            return;
        }
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                && header.isWillFlag() && header.willQos() > capabilities.maximumQos()) {
            // v5 Will QoS 不得高于服务端 Maximum QoS；v3 保持原行为（无该拒绝码）
            MetricsManagerHolder.get().recordDroppedMessage("qos_not_supported");
            rejected(source, placeholder, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_QOS_NOT_SUPPORTED,
                    context.getConfiguration());
            return;
        }
        MqttSession.Will will = parseWill(header, payload);
        long requestedExpiry = resolveSessionExpiry(header, mqttVersion, context.getConfiguration());
        long effectiveKeepAlive = effectiveKeepAlive(capabilities, header, mqttVersion);
        ConnectRequest request = new ConnectRequest(clientId, assignedClientId, username, mqttVersion,
                effectiveKeepAlive, header.isCleanSession(), requestedExpiry, will);
        ConnectResult result;
        try {
            result = context.getSessionManager().connect(source, request);
        } catch (SessionManager.ConnectRejectedException e) {
            MetricsManagerHolder.get().recordDroppedMessage("connect_rejected");
            dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
            rejected(source, placeholder, mqttVersion, rejectionCode(mqttVersion, e.reasonCode()),
                    context.getConfiguration());
            return;
        }
        MqttSession session = result.session();
        // connect 成功即计一次连接；若随后发现 TCP 已关闭，detach 会配对递减（净额 0）
        boolean counted = tryIncrementConnections();
        if (counted) {
            session.setConnectionCounted(true);
        }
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
        session.configureOutbound(clientProperties.receiveMaximum(),
                maxPendingMessages(context.getConfiguration()));

        long idleTimeout = session.getKeepalive() * MILLI_SECOND_PERIOD << 1;
        if (idleTimeout > 0 && source.getConnection() != null) {
            source.getConnection().onReadIdle(idleTimeout, () -> {
                if (source.isCurrent(session)) {
                    // 关闭 TCP，由 onDispose(detach) 统一走 SessionManager.detach：
                    // 此时连接已 dispose，满足 clearConnectionState 的前置条件，且 detach 的绑定校验可防重复
                    source.close();
                }
            });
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
        // 流控配置只属于胜出的 CONNECT：最后一个 isCurrent 检查之后才落到连接。
        // 若在解析属性后立即配置，同连接的并发 CONNECT（含被 takeover/拒绝的一方）会互相覆盖。
        source.configureFlowControl(capabilities, clientProperties.maximumPacketSize(),
                clientProperties.receiveMaximum(), clientProperties.topicAliasMaximum());
        ok(session, source, context, mqttVersion, result, capabilities, authMethod, authData);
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
                        MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL))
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

    /**
     * 构造成功 CONNACK
     * <p>
     * Response Information 是可选属性，仅在客户端请求且附加后仍不超过其 Maximum Packet Size
     * 时才写入；基础 CONNACK 本身的超限判定由调用方负责。
     *
     * @param connection          来源连接
     * @param session             服务端会话
     * @param result              连接结果
     * @param capabilities        服务端能力
     * @param mqttVersion         协议版本
     * @param responseInformation Response Information（可空）
     * @return 成功 CONNACK
     */
    static MqttConnAckMessage successConnAck(MqttConnection connection, MqttSession session,
                                             ConnectResult result, ServerCapabilities capabilities,
                                             byte mqttVersion, String responseInformation) {
        return successConnAck(connection, session, result, capabilities, mqttVersion,
                responseInformation, null, null);
    }

    static MqttConnAckMessage successConnAck(MqttConnection connection, MqttSession session,
                                             ConnectResult result, ServerCapabilities capabilities,
                                             byte mqttVersion, String responseInformation,
                                             String authMethod, byte[] authData) {
        MqttProperties extra = null;
        boolean includeResponseInformation = false;
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
            String assignedClientId = result.assignedClientId();
            boolean expiryChanged = result.sessionExpiryInterval() != session.getConnectSessionExpiry()
                    && result.sessionExpiryInterval() != Long.MAX_VALUE;
            includeResponseInformation = connection.isRequestResponseInformation()
                    && responseInformation != null && !responseInformation.isEmpty();
            boolean includeAuth = authMethod != null || (authData != null && authData.length > 0);
            if (assignedClientId != null || expiryChanged || includeAuth) {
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
                if (authMethod != null) {
                    extra.add(new MqttProperties.StringProperty(
                            MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), authMethod));
                }
                if (authData != null && authData.length > 0) {
                    extra.add(new MqttProperties.BinaryProperty(
                            MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), authData));
                }
            }
        }
        // MQTT 3.1 的 CONNACK byte1 bit0 是保留位，不写 sessionPresent
        boolean sessionPresent = result.sessionPresent()
                && mqttVersion != MqttVersion.MQTT_3_1.protocolLevel();
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, mqttVersion, sessionPresent, extra, capabilities);
        if (includeResponseInformation) {
            MqttProperties withResponse = new MqttProperties();
            if (extra != null) {
                for (MqttProperties.MqttProperty<?> property : extra.listAll()) {
                    withResponse.add(property);
                }
            }
            withResponse.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.RESPONSE_INFORMATION.value(), responseInformation));
            MqttConnAckMessage candidate = MqttMessageBuilder.connectAckMessage(
                    MqttConnectReturnCode.CONNECTION_ACCEPTED, mqttVersion, sessionPresent,
                    withResponse, capabilities);
            if (!connAckExceedsLimit(mqttVersion, candidate, connection.getClientMaximumPacketSize())) {
                ack = candidate;
            }
        }
        return ack;
    }

    private void ok(MqttSession session, MqttConnection connection, MqttReceiveContext context,
                    byte mqttVersion, ConnectResult result, ServerCapabilities capabilities,
                    String authMethod, byte[] authData) {
        if (!connection.isCurrent(session)) {
            return;
        }
        MqttConnAckMessage ack = successConnAck(connection, session, result, capabilities, mqttVersion,
                context.getConfiguration().getResponseInformation(), authMethod, authData);
        int clientMaximumPacketSize = connection.getClientMaximumPacketSize();
        if (connAckExceedsLimit(mqttVersion, ack, clientMaximumPacketSize)) {
            Integer size = null;
            try {
                size = MqttPacketSize.connAckSize(ack, mqttVersion);
            } catch (RuntimeException ignored) {
                // 尺寸不可计算，predicate 已记录告警，此处仅保留 unknown
            }
            log.warn("CONNACK exceeds client Maximum Packet Size for [{}]: size={}, limit={}",
                    session.getClientId(), size == null ? "unknown" : size, clientMaximumPacketSize);
            connection.close();
            return;
        }
        if (!connection.write(ack, false)) {
            return;
        }
        if (!connection.isCurrent(session)) {
            return;
        }
        // CONNACK 仅入队、无 flush 屏障；集群 Close 仍异步发送，远端时序不保证。
        // 此顺序只保证：不会对已失去会话绑定的连接广播 Close。
        ClusterRegistry registry = context.getClusterRegistry();
        if (registry != null && shouldBroadcastClose(context.getConfiguration(), connection, session)) {
            CloseMqttMessage closeMqttMessage = new CloseMqttMessage();
            closeMqttMessage.setClientId(session.getClientId());
            SchedulerTasks.subscribeOnCluster(contextHolder(),
                            registry.spreadPublishMessage(new ClusterMessage(closeMqttMessage)))
                    .subscribe();
        }
        session.resumeOutbound(connection);
        sendOfflineMessage(context.getSessionManager(), context.getMessageRegistry(), session, connection);
        if (connection.isCurrent(session)) {
            session.drainOutbound(connection);
        }
    }

    /**
     * 成功 CONNACK 是否超过客户端声明的 Maximum Packet Size
     * <p>
     * 仅 v5 且客户端声明了非零上限时检查；尺寸不可计算时按超限处理（fail closed）。
     *
     * @param mqttVersion             协议版本
     * @param ack                     成功 CONNACK
     * @param clientMaximumPacketSize 客户端 Maximum Packet Size（0=未声明）
     * @return true 表示不应发送、应关闭连接
     */
    static boolean connAckExceedsLimit(byte mqttVersion, MqttConnAckMessage ack, int clientMaximumPacketSize) {
        if (mqttVersion != MqttVersion.MQTT_5.protocolLevel() || clientMaximumPacketSize <= 0) {
            return false;
        }
        try {
            return MqttPacketSize.connAckSize(ack, mqttVersion) > clientMaximumPacketSize;
        } catch (RuntimeException e) {
            log.warn("CONNACK size cannot be computed, failing closed: {}", e.toString());
            return true;
        }
    }

    /**
     * 是否需要向集群广播 Close
     * <p>
     * 仅在集群启用且来源连接仍是该会话的当前绑定时广播；否则可能销毁远端旧会话，
     * 或在 takeover 后误伤后继连接。
     *
     * @param config  MQTT 配置
     * @param source  来源连接
     * @param session 会话
     * @return true 表示应广播
     */
    static boolean shouldBroadcastClose(MqttConfiguration config, MqttConnection source, MqttSession session) {
        return config != null && config.getClusterConfig() != null
                && config.getClusterConfig().isEnabled()
                && source != null && source.isCurrent(session);
    }

    static void sendOfflineMessage(SessionManager sessionManager, MessageRegistry messageRegistry,
                                   MqttSession session, MqttConnection connection) {
        List<SessionMessage> messages = messageRegistry.getSessionMessage(session.getClientId());
        if (messages == null || messages.isEmpty()) {
            return;
        }
        int index = 0;
        for (; index < messages.size(); index++) {
            if (!connection.isCurrent(session)) {
                break;
            }
            SessionMessage message = messages.get(index);
            MqttPublishMessage publish = message.toPublishMessage(session);
            if (publish == null) {
                if (message.isExpired(System.currentTimeMillis())) {
                    MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                    continue;
                }
                break;
            }
            PublishResult result = session.sendPublish(publish, connection);
            if (result == PublishResult.SUBMITTED || result == PublishResult.TOO_LARGE) {
                continue;
            }
            break;
        }
        if (index < messages.size()) {
            sessionManager.requeue(session, messages.subList(index, messages.size()));
        }
    }

    /**
     * 构造拒绝 CONNACK
     * <p>
     * v5 拒绝码需先由 v3 语义映射为 0x8x，再据此构造 Reason String/User Property 诊断属性；
     * 拒绝包不携带服务端能力属性。
     *
     * @param mqttVersion 协议版本
     * @param code        拒绝返回码（可能是 v3 语义）
     * @param config      MQTT 配置
     * @return 拒绝 CONNACK
     */
    static MqttConnAckMessage rejectedConnAck(byte mqttVersion, MqttConnectReturnCode code,
                                              MqttConfiguration config) {
        MqttProperties diagnostics = null;
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
            MqttConnectReturnCode effective = MqttMessageBuilder.v5ConnectReturnCode(code);
            diagnostics = ReasonProperties.buildAlways(mqttVersion, effective.byteValue() & 0xFF, config);
        }
        return MqttMessageBuilder.connectAckMessage(code, mqttVersion, false, diagnostics, null);
    }

    private void rejected(MqttConnection source, MqttSession session, byte mqttVersion,
                          MqttConnectReturnCode code, MqttConfiguration config) {
        MqttConnAckMessage ack = rejectedConnAck(mqttVersion, code, config);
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

    /**
     * 尝试递增连接数指标
     * <p>
     * 已知残余：increment 与 {@link MqttSession#setConnectionCounted(boolean)} 不在 clientId 锁内，
     * 与同 clientId 的 takeover/destroy 之间存在极窄窗口，可能导致连接数指标永久 +1。
     * 仅影响 metric，不影响连接准入；后续可将 increment 与置位收口到会话锁内。
     *
     * @return true 表示递增成功，调用方应将会话标记为已计数
     */
    private boolean tryIncrementConnections() {
        try {
            MetricsManagerHolder.get().incrementConnections();
            return true;
        } catch (Exception e) {
            log.warn("increment connections metric failed", e);
            return false;
        }
    }

    /**
     * CONNECT 客户端声明的流控与请求信息标志
     */
    record ClientProperties(int maximumPacketSize, int receiveMaximum, int topicAliasMaximum,
                            boolean requestProblemInformation,
                            boolean requestResponseInformation,
                            String authenticationMethod,
                            byte[] authenticationData) {

        static final ClientProperties DEFAULT = new ClientProperties(0,
                ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM, 0, true, false, null, null);

        /**
         * 解析并校验 v5 CONNECT 属性
         *
         * @param header CONNECT 可变头
         * @return 属性；Receive Maximum=0、Maximum Packet Size=0 或信息标志非 0/1 返回 null
         */
        static ClientProperties parse(MqttConnectVariableHeader header) {
            if (header == null) {
                return DEFAULT;
            }
            MqttProperties properties = header.properties();
            Long maximumPacketSize = MqttPropertiesUtils.getUnsignedInt(properties,
                    MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE);
            if (maximumPacketSize != null && maximumPacketSize == 0) {
                return null;
            }
            Long receiveMaximum = MqttPropertiesUtils.getUnsignedInt(properties,
                    MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM);
            if (receiveMaximum != null && receiveMaximum == 0) {
                return null;
            }
            Integer requestProblem = MqttPropertiesUtils.getInt(properties,
                    MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION);
            if (requestProblem != null && requestProblem != 0 && requestProblem != 1) {
                return null;
            }
            Integer requestResponse = MqttPropertiesUtils.getInt(properties,
                    MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION);
            if (requestResponse != null && requestResponse != 0 && requestResponse != 1) {
                return null;
            }
            Long topicAliasMaximum = MqttPropertiesUtils.getUnsignedInt(properties,
                    MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM);
            int maxPacket = maximumPacketSize == null ? 0
                    : (int) Math.min(maximumPacketSize, 268435455);
            int receive = receiveMaximum == null ? ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM
                    : (int) Math.min(receiveMaximum, ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM);
            int alias = topicAliasMaximum == null ? 0
                    : (int) Math.min(topicAliasMaximum, ServerCapabilities.MAX_TOPIC_ALIAS_MAXIMUM);
            String authenticationMethod = MqttPropertiesUtils.getString(properties,
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD);
            if (authenticationMethod != null && authenticationMethod.isEmpty()) {
                return null;
            }
            byte[] authenticationData = MqttPropertiesUtils.getBinary(properties,
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA);
            return new ClientProperties(maxPacket, receive, alias,
                    requestProblem == null || requestProblem == 1,
                    requestResponse != null && requestResponse == 1,
                    authenticationMethod, authenticationData);
        }
    }

    /**
     * 计算有效 Keep Alive
     * <p>
     * 仅 MQTT 5 支持 Server Keep Alive 覆盖；v3 始终使用客户端声明的值。
     *
     * @param config      MQTT 配置
     * @param header      CONNECT 可变头
     * @param mqttVersion 协议版本
     * @return 有效 Keep Alive（秒）
     */
    static long effectiveKeepAlive(MqttConfiguration config, MqttConnectVariableHeader header,
                                   byte mqttVersion) {
        return effectiveKeepAlive(ServerCapabilities.from(config), header, mqttVersion);
    }

    /**
     * 使用已派生的能力集计算有效 Keep Alive，避免重复归一化
     *
     * @param capabilities 服务端能力
     * @param header       CONNECT 可变头
     * @param mqttVersion  协议版本
     * @return 有效 Keep Alive（秒）
     */
    private static long effectiveKeepAlive(ServerCapabilities capabilities, MqttConnectVariableHeader header,
                                           byte mqttVersion) {
        if (mqttVersion != MqttVersion.MQTT_5.protocolLevel()) {
            return header.keepAliveTimeSeconds();
        }
        return capabilities.serverKeepAliveSeconds() != null
                ? capabilities.serverKeepAliveSeconds() : header.keepAliveTimeSeconds();
    }

    /**
     * 出站待发队列上限
     *
     * @param config MQTT 配置
     * @return 上限，0=不限制
     */
    static int maxPendingMessages(MqttConfiguration config) {
        Integer value = config.getMaxPendingMessages();
        return value == null ? 10000 : value;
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

    private void dispatchConnectionLost(String clientId, String username,
                                        MqttReceiveContext context, SessionStatus status) {
        ConnectionLostMessage message = connectionLostMessage(clientId, username, status);
        context.dispatch(d -> d.onConnectionLost(message)
                .subscribeOn(contextHolder().getDispatchScheduler())
                .subscribe());
    }

    static ConnectionLostMessage connectionLostMessage(String clientId, String username, SessionStatus status) {
        return ConnectionLostMessage.builder()
                .clientId(clientId)
                .username(username)
                .status(status)
                .build();
    }

    static ConnectMessage toConnectMessage(MqttSession session, MqttConnectVariableHeader header) {
        return ConnectMessage.builder()
                .clientId(session.getClientId())
                .username(session.getUsername())
                .protocolName(header.name())
                .version(header.version())
                .keepAlive((int) session.getKeepalive())
                .build();
    }
}
