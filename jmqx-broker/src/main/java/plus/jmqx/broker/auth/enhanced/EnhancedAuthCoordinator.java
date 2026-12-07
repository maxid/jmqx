package plus.jmqx.broker.auth.enhanced;

import io.netty.channel.EventLoop;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;

import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * 增强认证协调器：连接级状态机、轮次、超时与 Provider 卸载。
 * <p>Provider 会话状态只在连接 EventLoop 上推进；卸载结果通过 EventLoop 回投。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
@Slf4j
public final class EnhancedAuthCoordinator {

    private static final byte AUTH_SUCCESS = 0x00;
    private static final byte AUTH_CONTINUE = 0x18;
    private static final byte AUTH_REAUTHENTICATE = 0x19;
    private static final byte REASON_PROTOCOL_ERROR = (byte) 0x82;
    private static final byte REASON_NOT_AUTHORIZED = (byte) 0x87;
    private static final int DEFAULT_TIMEOUT_SECONDS = 30;
    private static final int DEFAULT_MAX_ROUNDS = 10;

    private final EnhancedAuthRegistry registry;
    private final EnhancedAuthExecutor executor;
    private final MqttConfiguration config;

    public EnhancedAuthCoordinator(EnhancedAuthRegistry registry, EnhancedAuthExecutor executor,
                                   MqttConfiguration config) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.config = config;
    }

    /**
     * 启动 CONNECT 阶段的认证交换。
     *
     * @param connection 来源连接
     * @param method     方法名
     * @param data       CONNECT Authentication Data
     * @param clientId   已解析的 clientId
     * @param username   CONNECT username，可空
     * @param completion 完成回调
     */
    public void startConnect(MqttConnection connection, String method, byte[] data,
                             String clientId, String username,
                             EnhancedAuthCompletion completion) {
        EnhancedAuthProvider provider = registry.find(method);
        if (provider == null) {
            completion.failure(REASON_NOT_AUTHORIZED);
            return;
        }
        // 增强认证由本协调器的单轮超时治理，取消 CONNECT 前鉴权延迟关闭
        connection.cancelDelayClose();
        // 防御性释放可能残留的状态，避免覆盖时泄漏会话或超时任务
        connection.clearEnhancedAuth();
        EnhancedAuthState state = new EnhancedAuthState(method, provider, completion,
                EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT, clientId, username);
        connection.setEnhancedAuthState(state);
        start(connection, state, data);
    }

    /**
     * 启动连接后重认证。
     *
     * @param connection 连接
     * @param method     AUTH 中的方法名，可空（沿用 CONNECT）
     * @param data       Authentication Data
     */
    public void startReauth(MqttConnection connection, String method, byte[] data) {
        EnhancedAuthState current = connection.getEnhancedAuthState();
        if (current == null || current.phase() != EnhancedAuthState.Phase.CONNECTED) {
            protocolError(connection);
            return;
        }
        String effective = method == null || method.isEmpty() ? current.method() : method;
        if (!effective.equals(current.method())) {
            protocolError(connection);
            return;
        }
        EnhancedAuthProvider provider = registry.find(effective);
        if (provider == null) {
            protocolError(connection);
            return;
        }
        MqttSession session = connection.currentSession();
        EnhancedAuthState state = new EnhancedAuthState(effective, provider,
                new ReauthCompletion(connection, effective, current.clientId()),
                EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT,
                current.clientId(), session == null ? current.username() : session.getUsername());
        connection.setEnhancedAuthState(state);
        MetricsManagerHolder.get().recordReauthStarted();
        start(connection, state, data);
    }

    /**
     * 处理 AUTH 报文。
     *
     * @param connection 来源连接
     * @param reasonCode AUTH reason code
     * @param properties AUTH 属性
     */
    public void onAuth(MqttConnection connection, byte reasonCode, MqttProperties properties) {
        if (connection == null) {
            return;
        }
        EnhancedAuthState state = connection.getEnhancedAuthState();
        if (state == null || state.phase() == EnhancedAuthState.Phase.CLOSED) {
            protocolError(connection);
            return;
        }
        if (reasonCode == AUTH_REAUTHENTICATE) {
            if (state.phase() != EnhancedAuthState.Phase.CONNECTED) {
                protocolError(connection);
                return;
            }
            startReauth(connection, authMethod(properties), authData(properties));
            return;
        }
        if (reasonCode != AUTH_CONTINUE) {
            protocolError(connection);
            return;
        }
        if (state.phase() != EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT
                && state.phase() != EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT) {
            protocolError(connection);
            return;
        }
        if (state.inFlight()) {
            protocolError(connection);
            return;
        }
        String method = authMethod(properties);
        if (method != null && !method.equals(state.method())) {
            protocolError(connection);
            return;
        }
        // 超时只度量客户端等待；Provider 执行期间停止计时，CONTINUE 时重新调度
        cancelTimeout(state);
        advance(connection, state, authData(properties));
    }

    private void start(MqttConnection connection, EnhancedAuthState state, byte[] data) {
        EnhancedAuthContext context = new EnhancedAuthContext(state.clientId(), state.username(),
                state.method(), (byte) 5,
                state.phase() == EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT);
        AtomicReference<EnhancedAuthSession> created = new AtomicReference<>();
        invoke(connection, state, () -> {
            EnhancedAuthSession session = state.provider().start(context);
            if (session == null) {
                return AuthStep.failure(REASON_NOT_AUTHORIZED);
            }
            // 会话发布必须回到 EventLoop；卸载线程只把引用带回回调
            created.set(session);
            return session.next(data == null ? new byte[0] : data);
        }, step -> {
            EnhancedAuthSession session = created.get();
            if (session != null) {
                if (state.phase() == EnhancedAuthState.Phase.CLOSED
                        || connection.getEnhancedAuthState() != state) {
                    closeQuietly(session);
                } else {
                    state.session(session);
                }
            }
            handleStep(connection, state, step);
        });
    }

    private void advance(MqttConnection connection, EnhancedAuthState state, byte[] data) {
        EnhancedAuthSession session = state.session();
        if (session == null) {
            protocolError(connection);
            return;
        }
        invoke(connection, state, () -> session.next(data == null ? new byte[0] : data),
                step -> handleStep(connection, state, step));
    }

    private void invoke(MqttConnection connection, EnhancedAuthState state,
                        Supplier<AuthStep> action, Consumer<AuthStep> callback) {
        state.inFlight(true);
        executor.execute(state.provider().requiresOffload(), action, step -> {
            AuthStep safe = step == null ? AuthStep.failure(REASON_NOT_AUTHORIZED) : step;
            runOnEventLoop(connection, () -> {
                try {
                    callback.accept(safe);
                } catch (RuntimeException e) {
                    log.warn("enhanced auth callback failed: clientId=[{}], method=[{}], error={}",
                            state.clientId(), state.method(), e.getClass().getName());
                    state.inFlight(false);
                    fail(connection, state, REASON_NOT_AUTHORIZED);
                }
            });
        });
    }

    private void handleStep(MqttConnection connection, EnhancedAuthState state, AuthStep step) {
        state.inFlight(false);
        if (state.phase() == EnhancedAuthState.Phase.CLOSED
                || connection.getEnhancedAuthState() != state) {
            // 连接已关闭或状态被替换：在 EventLoop 上统一回收会话，覆盖延迟关闭
            state.releaseSession();
            return;
        }
        cancelTimeout(state);
        EnhancedAuthState.Phase phase = state.phase();
        switch (step.status()) {
            case CONTINUE:
                if (state.incrementRounds() > maxRounds()) {
                    MetricsManagerHolder.get().recordEnhancedAuthRoundExceeded();
                    if (phase == EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT) {
                        MetricsManagerHolder.get().recordReauthFailed();
                    }
                    log.warn("enhanced auth round limit exceeded: clientId=[{}], method=[{}], "
                                    + "rounds={}, maxRounds={}",
                            state.clientId(), state.method(), state.rounds(), maxRounds());
                    fail(connection, state, REASON_NOT_AUTHORIZED);
                    return;
                }
                if (!sendAuth(connection, state, AUTH_CONTINUE, step.data())) {
                    recordFailure(phase);
                    log.warn("enhanced auth AUTH write failed: clientId=[{}], method=[{}], "
                            + "rounds={}", state.clientId(), state.method(), state.rounds());
                    fail(connection, state, REASON_NOT_AUTHORIZED);
                    return;
                }
                scheduleTimeout(connection, state);
                return;
            case SUCCESS:
                state.releaseSession();
                state.phase(EnhancedAuthState.Phase.CONNECTED);
                if (phase == EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT) {
                    MetricsManagerHolder.get().recordEnhancedAuthSucceeded();
                }
                try {
                    state.completion().success(step.data());
                } finally {
                    // success 回调抛异常时抑制 failure 通知是有意为之：
                    // 避免 CONNECT 已成功建会话后又回失败 CONNACK；
                    // 传输关闭由调用方（ConnectProcessor）负责。
                    state.clearCompletion();
                }
                return;
            case FAILURE:
            default:
                recordFailure(phase);
                fail(connection, state, step.reasonCode());
        }
    }

    private void fail(MqttConnection connection, EnhancedAuthState state, byte reasonCode) {
        cancelTimeout(state);
        if (!connection.clearEnhancedAuth(state)) {
            // 状态已被替换或已清理：只关闭本状态，不能动新状态
            state.closeSession();
        }
        state.completion().failure(reasonCode);
    }

    private boolean sendAuth(MqttConnection connection, EnhancedAuthState state,
                             byte reasonCode, byte[] data) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), state.method()));
        if (data != null && data.length > 0) {
            properties.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), data));
        }
        return connection.write(MqttMessageBuilder.authMessage(reasonCode, properties), false);
    }

    private void scheduleTimeout(MqttConnection connection, EnhancedAuthState state) {
        cancelTimeout(state);
        // 控制线程 onAuth 可能与 EventLoop handleStep 交错：
        // Provider 执行中、状态已替换或已关闭时不再武装计时器
        if (state.inFlight()
                || connection.getEnhancedAuthState() != state
                || state.phase() == EnhancedAuthState.Phase.CLOSED) {
            return;
        }
        if (connection.getConnection() == null) {
            return;
        }
        state.timeoutTask(connection.getConnection().channel().eventLoop().schedule(() -> {
            if (connection.getEnhancedAuthState() != state
                    || state.phase() == EnhancedAuthState.Phase.CLOSED) {
                return;
            }
            MetricsManagerHolder.get().recordEnhancedAuthTimeout();
            if (state.phase() == EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT) {
                MetricsManagerHolder.get().recordReauthFailed();
            }
            log.warn("enhanced auth timeout: clientId=[{}], method=[{}], rounds={}, phase={}",
                    state.clientId(), state.method(), state.rounds(), state.phase());
            state.inFlight(false);
            fail(connection, state, REASON_NOT_AUTHORIZED);
        }, timeoutSeconds(), TimeUnit.SECONDS));
    }

    private static void cancelTimeout(EnhancedAuthState state) {
        ScheduledFuture<?> task = state.timeoutTask();
        if (task != null) {
            task.cancel(false);
            state.timeoutTask(null);
        }
    }

    private static void runOnEventLoop(MqttConnection connection, Runnable task) {
        if (connection.getConnection() == null) {
            task.run();
            return;
        }
        EventLoop eventLoop = connection.getConnection().channel().eventLoop();
        if (eventLoop.inEventLoop()) {
            task.run();
            return;
        }
        try {
            eventLoop.execute(task);
        } catch (RejectedExecutionException e) {
            // EventLoop 已终止：此时回调不再与 Provider 执行并发，inline 执行避免延迟关闭落空
            task.run();
        }
    }

    private void protocolError(MqttConnection connection) {
        MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
        if (connection == null) {
            return;
        }
        EnhancedAuthState state = connection.getEnhancedAuthState();
        EnhancedAuthState.Phase phase = state == null ? null : state.phase();
        log.warn("enhanced auth protocol error: clientId=[{}], method=[{}], rounds={}, phase={}",
                state == null ? null : state.clientId(),
                state == null ? null : state.method(),
                state == null ? 0 : state.rounds(),
                phase);
        if (phase == EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT) {
            // CONNECT 阶段由 ConnectProcessor 回 CONNACK，不能先写 DISCONNECT
            connection.clearEnhancedAuth();
            state.completion().failure(REASON_PROTOCOL_ERROR);
            return;
        }
        connection.clearEnhancedAuth();
        // CONNECT 阶段 placeholder 尚未写入 protocolVersion，不能依赖 connection.isV5()
        connection.writeAndClose(MqttMessageBuilder.disconnectMessage(REASON_PROTOCOL_ERROR,
                MqttProperties.NO_PROPERTIES));
    }

    private static void closeQuietly(EnhancedAuthSession session) {
        try {
            session.close();
        } catch (RuntimeException e) {
            log.debug("enhanced auth session close failed: {}", e.getClass().getName());
        }
    }

    private static void recordFailure(EnhancedAuthState.Phase phase) {
        if (phase == EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT) {
            MetricsManagerHolder.get().recordReauthFailed();
        } else {
            MetricsManagerHolder.get().recordEnhancedAuthFailed();
        }
    }

    private static String authMethod(MqttProperties properties) {
        return properties == null ? null : MqttPropertiesUtils.getString(properties,
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD);
    }

    private static byte[] authData(MqttProperties properties) {
        if (properties == null) {
            return new byte[0];
        }
        byte[] data = MqttPropertiesUtils.getBinary(properties,
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA);
        return data == null ? new byte[0] : data;
    }

    private int timeoutSeconds() {
        Long value = config == null ? null : config.getEnhancedAuthTimeoutSeconds();
        if (value == null || value <= 0) {
            return DEFAULT_TIMEOUT_SECONDS;
        }
        return (int) Math.min(value, Integer.MAX_VALUE);
    }

    private int maxRounds() {
        Integer value = config == null ? null : config.getEnhancedAuthMaxRounds();
        return value == null || value <= 0 ? DEFAULT_MAX_ROUNDS : value;
    }

    /**
     * 重认证成功回 AUTH 0x00，失败回 DISCONNECT 0x87。
     */
    private final class ReauthCompletion implements EnhancedAuthCompletion {

        private final MqttConnection connection;
        private final String method;
        private final String clientId;

        private ReauthCompletion(MqttConnection connection, String method, String clientId) {
            this.connection = connection;
            this.method = method;
            this.clientId = clientId;
        }

        @Override
        public void success(byte[] finalData) {
            MqttProperties properties = new MqttProperties();
            properties.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), method));
            if (finalData != null && finalData.length > 0) {
                properties.add(new MqttProperties.BinaryProperty(
                        MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), finalData));
            }
            boolean written = connection.write(
                    MqttMessageBuilder.authMessage(AUTH_SUCCESS, properties), false);
            if (!written) {
                MetricsManagerHolder.get().recordReauthFailed();
                log.warn("reauth AUTH 0x00 write failed: clientId=[{}], method=[{}]",
                        clientId, method);
                connection.close();
                return;
            }
            MetricsManagerHolder.get().recordReauthSucceeded();
        }

        @Override
        public void failure(byte reasonCode) {
            connection.writeAndClose(MqttMessageBuilder.disconnectMessage(REASON_NOT_AUTHORIZED,
                    MqttProperties.NO_PROPERTIES));
        }
    }
}
