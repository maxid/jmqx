package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthCoordinator;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthState;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.context.MqttReceiveContext;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.List;

/**
 * AUTH 报文处理。
 *
 * @author maxid
 * @since 2026/12/6
 */
@Slf4j
public class AuthProcessor extends NamespceMessageProcessor<MqttMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    static {
        MESSAGE_TYPES.add(MqttMessageType.AUTH);
    }

    @Override
    public List<MqttMessageType> getMqttMessageTypes() {
        return MESSAGE_TYPES;
    }

    @Override
    public Class<AuthMessageType> getMessageType() {
        return AuthMessageType.class;
    }

    @Override
    public void process(MessageWrapper<MqttMessage> wrapper, MqttSession session, ContextView view) {
        MqttReceiveContext context = (MqttReceiveContext) view.get(ReceiveContext.class);
        MqttConnection connection = wrapper.getConnection() != null
                ? wrapper.getConnection() : session.getMqttConnection();
        MqttMessage message = wrapper.getMessage();
        if (!(message.variableHeader() instanceof MqttReasonCodeAndPropertiesVariableHeader header)
                || shouldRejectHeader(connection, header)) {
            protocolError(connection);
            return;
        }
        try {
            new EnhancedAuthCoordinator(context.getEnhancedAuthRegistry(),
                    context.getEnhancedAuthExecutor(), context.getConfiguration())
                    .onAuth(connection, header.reasonCode(),
                            header.properties() == null
                                    ? MqttProperties.NO_PROPERTIES : header.properties());
        } catch (RuntimeException e) {
            log.warn("AUTH process failed clientId={}", session.getClientId(), e);
            protocolError(connection);
        }
    }

    /**
     * AUTH 入口判定：无状态、v3、原因码非法、重认证时机错误时拒绝。
     *
     * @param connection 来源连接
     * @param header     AUTH 可变头
     * @return true 表示应关闭连接
     */
    static boolean shouldRejectHeader(MqttConnection connection,
                                      MqttReasonCodeAndPropertiesVariableHeader header) {
        if (connection == null || header == null) {
            return true;
        }
        EnhancedAuthState state = connection.getEnhancedAuthState();
        if (state == null) {
            return true;
        }
        byte reason = header.reasonCode();
        if (reason == (byte) 0x19) {
            return state.phase() != EnhancedAuthState.Phase.CONNECTED;
        }
        if (reason != (byte) 0x18) {
            return true;
        }
        return state.phase() != EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT
                && state.phase() != EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT;
    }

    private static void protocolError(MqttConnection connection) {
        MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
        if (connection == null) {
            return;
        }
        EnhancedAuthState state = connection.getEnhancedAuthState();
        if (state != null && state.phase() == EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT) {
            if (!connection.clearEnhancedAuth(state)) {
                state.closeSession();
            }
            state.completion().failure(MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue());
        } else if (state != null) {
            connection.writeAndClose(MqttMessageBuilder.disconnectMessage(
                    MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue(),
                    MqttProperties.NO_PROPERTIES));
        } else {
            connection.close();
        }
    }

    /**
     * AUTH 处理器消息类型标记（仅用于处理器分类，不实例化）。
     */
    public static final class AuthMessageType {
        private AuthMessageType() {
        }
    }
}
