package plus.jmqx.broker.mqtt.context;

import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthState;
import plus.jmqx.broker.cluster.ClusterReceiver;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttDisconnectInfo;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.ReasonProperties;
import plus.jmqx.broker.mqtt.message.dispatch.PingReqHandler;
import plus.jmqx.broker.mqtt.transport.Transport;

import java.net.SocketException;

/**
 * MQTT服务上下文
 *
 * @author maxid
 * @since 2025/4/9 18:14
 */
@Slf4j
@Getter
@Setter
public class MqttReceiveContext extends AbstractReceiveContext<MqttConfiguration> {

    private final ClusterReceiver clusterReceiver;

    /**
     * 创建 MQTT 上下文并注册集群接收器
     *
     * @param configuration MQTT 配置
     * @param transport     传输实现
     */
    public MqttReceiveContext(MqttConfiguration configuration, Transport<MqttConfiguration> transport) {
        super(configuration, transport);
        this.clusterReceiver = new ClusterReceiver(this);
        this.clusterReceiver.registry();
    }

    /**
     * 绑定连接并订阅其入站消息流
     *
     * @param connection 网络连接
     */
    public void apply(MqttConnection connection) {
        MqttSession session = connection.currentSession();
        if (session == null) {
            return;
        }
        session.registryDelayTcpClose();
        connection.getConnection().inbound()
                .receiveObject()
                .cast(MqttMessage.class)
                .onErrorContinue((err, msg) -> log.error("on message error {}", msg, err))
                .filter(mqttMessage -> handleDecoded(connection, mqttMessage, getConfiguration()))
                .subscribe(
                        mqttMessage -> {
                            // 连接已被接管/销毁时，currentSession 为 null 或不再是当前绑定；丢弃迟到入站消息
                            MqttSession current = connection.currentSession();
                            if (current == null || !connection.isCurrent(current)) {
                                return;
                            }
                            MqttMessage effective = resolveInboundAlias(connection, current, mqttMessage,
                                    getConfiguration());
                            if (effective == null) {
                                return;
                            }
                            // 在入站事件循环同步记录 DISCONNECT 意图，避免 TCP 关闭先于 control 线程处理
                            if (shouldRecordDisconnect(current, effective)) {
                                MqttDisconnectInfo disconnect = MqttDisconnectInfo.from(effective);
                                if (disconnect.hasInvalidSessionExpiry(current.getConnectSessionExpiry())) {
                                    MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
                                    byte reasonCode = MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue();
                                    MqttProperties diagnostics = ReasonProperties.buildAlways(
                                            current.getProtocolVersion(), reasonCode & 0xFF, getConfiguration());
                                    connection.closeWithDisconnect(reasonCode, diagnostics);
                                    return;
                                }
                                connection.recordDisconnect(disconnect);
                            }
                            this.accept(connection,
                                    new MessageWrapper<>(effective, System.currentTimeMillis(), Boolean.FALSE));
                        },
                        err -> onInboundTerminalError(connection.currentSession(), err));
    }

    /**
     * 兼容旧入口
     *
     * @param session 会话
     */
    @Deprecated
    public void apply(MqttSession session) {
        if (session.getMqttConnection() != null) {
            apply(session.getMqttConnection());
        }
    }

    /**
     * 按连接当前会话分发
     *
     * @param connection 网络连接
     * @param message    消息包装
     */
    public void accept(MqttConnection connection, MessageWrapper<MqttMessage> message) {
        MqttSession session = connection.currentSession();
        if (session == null || !connection.isCurrent(session)) {
            return;
        }
        MqttMessageType messageType = message.getMessage().fixedHeader().messageType();
        EnhancedAuthState authState = connection.getEnhancedAuthState();
        if (enhancedAuthBlocks(authState, messageType)) {
            MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
            if (authState.phase() == EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT) {
                if (!connection.clearEnhancedAuth(authState)) {
                    authState.closeSession();
                }
                authState.completion().failure(MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue());
            } else {
                connection.writeAndClose(MqttMessageBuilder.disconnectMessage(
                        MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue(),
                        MqttProperties.NO_PROPERTIES));
            }
            return;
        }
        if (session.getStatus() != SessionStatus.ONLINE
                && messageType != MqttMessageType.CONNECT
                && !enhancedAuthAllowsAuth(authState, messageType)) {
            // CONNECT 尚未完成或会话不在线（resume 前 OFFLINE 窗口）：丢弃流水线报文
            return;
        }
        message.setConnection(connection);
        this.accept(session, message);
    }

    /**
     * 接收并分发消息到消息处理器
     * <p>
     * PINGREQ 不进 Sink：当前 EventLoop 写 PINGRESP，心跳回调切到 {@code dispatchScheduler}。
     *
     * @param session 会话
     * @param message 消息包装
     */
    @Override
    public void accept(MqttSession session, MessageWrapper<MqttMessage> message) {
        // PINGREQ 旁路：先 PONG 保活，再异步 onPing，避免心跳挤占控制通道
        if (message.getMessage().fixedHeader().messageType() == MqttMessageType.PINGREQ) {
            PingReqHandler.pongAndDispatch(session, contextHolder());
            return;
        }
        this.getMessageDispatcher().dispatch(session, message, this);
    }

    /**
     * 判断是否应同步记录 DISCONNECT 意图
     * <p>
     * 与 {@link #accept(MqttConnection, MessageWrapper)} 的 ONLINE 门禁保持一致：
     * INIT 阶段被丢弃的 DISCONNECT 不能在会话转为 ONLINE 后错误抑制 Will。
     *
     * @param session 会话
     * @param message 入站消息
     * @return 是否记录
     */
    static boolean shouldRecordDisconnect(MqttSession session, MqttMessage message) {
        return session != null
                && message.fixedHeader().messageType() == MqttMessageType.DISCONNECT
                && session.getStatus() == SessionStatus.ONLINE;
    }

    /**
     * 认证等待期是否拒绝该报文。
     *
     * @param state 增强认证状态，可空
     * @param type  报文类型
     * @return true 表示应以 0x82 断开
     */
    static boolean enhancedAuthBlocks(EnhancedAuthState state, MqttMessageType type) {
        return state != null
                && (state.phase() == EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT
                        || state.phase() == EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT)
                && type != MqttMessageType.AUTH;
    }

    /**
     * INIT 会话是否应放行 AUTH。
     * <p>AUTH 一律进入处理器：无增强状态（v3/普通 v5）由处理器按协议错误关闭。</p>
     *
     * @param state 增强认证状态，可空
     * @param type  报文类型
     * @return true 表示放行
     */
    static boolean enhancedAuthAllowsAuth(EnhancedAuthState state, MqttMessageType type) {
        return type == MqttMessageType.AUTH;
    }

    /**
     * 处理解码结果；失败时按协议关闭连接
     *
     * @param connection 连接
     * @param message    入站消息
     * @param config     配置
     * @return true 解码成功
     */
    static boolean handleDecoded(MqttConnection connection, MqttMessage message, MqttConfiguration config) {
        if (message.decoderResult().isSuccess()) {
            return true;
        }
        Throwable cause = message.decoderResult().cause();
        boolean tooLarge = isTooLongFrame(cause);
        MqttSession session = connection.currentSession();
        MqttMessageType messageType = message.fixedHeader() == null
                ? null : message.fixedHeader().messageType();
        log.debug("Inbound decode failed: clientId={}, messageType={}, tooLarge={}, cause={}: {}",
                session == null ? null : session.getClientId(),
                messageType, tooLarge,
                cause == null ? null : cause.getClass().getName(),
                cause == null ? null : cause.getMessage());
        MetricsManagerHolder.get().recordDroppedMessage(decodeFailureMetric(tooLarge));
        if (connection.isV5()) {
            byte reasonCode = decodeFailureReason(tooLarge);
            MqttProperties diagnostics = ReasonProperties.buildAlways(
                    MqttVersion.MQTT_5.protocolLevel(), reasonCode & 0xFF, config);
            connection.closeWithDisconnect(reasonCode, diagnostics);
        } else {
            connection.close();
        }
        return false;
    }

    /**
     * 判断是否为超大报文
     *
     * @param cause 解码失败原因
     * @return 是否为 TooLongFrameException
     */
    static boolean isTooLongFrame(Throwable cause) {
        Throwable current = cause;
        while (current != null) {
            if (current instanceof TooLongFrameException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * 解码失败对应的丢弃指标
     *
     * @param cause 解码失败原因
     * @return packet_too_large 或 malformed_packet
     */
    static String decodeFailureMetric(Throwable cause) {
        return decodeFailureMetric(isTooLongFrame(cause));
    }

    static String decodeFailureMetric(boolean tooLarge) {
        return tooLarge ? "packet_too_large" : "malformed_packet";
    }

    /**
     * 解码失败对应的 DISCONNECT reason code
     *
     * @param cause 解码失败原因
     * @return 0x95 或 0x81
     */
    static byte decodeFailureReason(Throwable cause) {
        return decodeFailureReason(isTooLongFrame(cause));
    }

    static byte decodeFailureReason(boolean tooLarge) {
        return tooLarge
                ? MqttReasonCodes.Disconnect.PACKET_TOO_LARGE.byteValue()
                : MqttReasonCodes.Disconnect.MALFORMED_PACKET.byteValue();
    }

    /**
     * 连接是否已完成 v5 CONNECT
     *
     * @param connection 连接
     * @return 是否为 v5
     */
    static boolean isV5(MqttConnection connection) {
        return connection != null && connection.isV5();
    }

    /**
     * 在连接事件循环内解析入站 Topic Alias，保证别名表更新顺序与报文顺序一致
     *
     * @param connection 连接
     * @param session    当前会话
     * @param message    入站消息
     * @param config     配置
     * @return 重写后的消息；协议错误已关闭连接时返回 null
     */
    static MqttMessage resolveInboundAlias(MqttConnection connection, MqttSession session,
                                           MqttMessage message, MqttConfiguration config) {
        if (!(message instanceof MqttPublishMessage publish)
                || session.getStatus() != SessionStatus.ONLINE
                || session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()) {
            return message;
        }
        MqttConnection.InboundPublish resolved = connection.resolveInboundPublish(publish);
        if (!resolved.ok()) {
            boolean aliasInvalid = resolved.errorCode()
                    == MqttReasonCodes.Disconnect.TOPIC_ALIAS_INVALID.byteValue();
            log.debug("Inbound Topic Alias rejected: clientId={}, topic={}, packetId={}, reasonCode={}",
                    session.getClientId(), publish.variableHeader().topicName(),
                    publish.variableHeader().packetId(), resolved.errorCode() & 0xFF);
            MetricsManagerHolder.get().recordDroppedMessage(
                    aliasInvalid ? "topic_alias_invalid" : "protocol_error");
            // 入站框架在 onNext 返回后会释放原始报文，这里不得释放，避免重复释放；
            // 失败分支不返回生效消息，原始报文的唯一引用由框架回收。
            MqttProperties diagnostics = ReasonProperties.buildAlways(
                    session.getProtocolVersion(), resolved.errorCode() & 0xFF, config);
            connection.closeWithDisconnect(resolved.errorCode(), diagnostics);
            return null;
        }
        if (resolved.message() != publish) {
            // duplicate() 共享原始 payload 引用计数，不新增引用；HeadIntercept 在 dispatch 时
            // 同步 retain 保证生效消息跨线程存活，原消息随后由入站框架释放，最终由 dispatcher
            // 释放该 retain。此处不得释放原消息，否则会与框架的释放叠加导致 buffer 提前失效。
            return resolved.message();
        }
        return message;
    }

    private void onInboundTerminalError(MqttSession session, Throwable err) {
        if (session == null) {
            return;
        }
        if (isBenignDisconnect(err)) {
            log.debug("Session inbound closed: clientId={}, {}", session.getClientId(), err.toString());
            return;
        }
        log.warn("Session inbound error: clientId={}", session.getClientId(), err);
    }

    private static boolean isBenignDisconnect(Throwable err) {
        if (err instanceof SocketException) {
            String msg = err.getMessage();
            return msg != null && (msg.contains("Connection reset") || msg.contains("Broken pipe"));
        }
        return false;
    }

}
