package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttDisconnectInfo;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import plus.jmqx.broker.mqtt.message.PublishProperties;
import plus.jmqx.broker.mqtt.message.ReasonProperties;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.message.SubscriptionDelivery;
import plus.jmqx.broker.mqtt.message.dispatch.DisconnectMessage;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.retry.Ack;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.netty.Connection;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * PINGRESP、PINGREQ、DISCONNECT、PUBCOMP、PUBREC、PUBREL 消息流程处理
 *
 * @author maxid
 * @since 2025/4/9 15:28
 */
@Slf4j
public class CommonProcessor extends NamespceMessageProcessor<MqttMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    static {
        MESSAGE_TYPES.add(MqttMessageType.PINGRESP);
        MESSAGE_TYPES.add(MqttMessageType.PINGREQ);
        MESSAGE_TYPES.add(MqttMessageType.DISCONNECT);
        MESSAGE_TYPES.add(MqttMessageType.PUBCOMP);
        MESSAGE_TYPES.add(MqttMessageType.PUBREC);
        MESSAGE_TYPES.add(MqttMessageType.PUBREL);
    }

    /**
     * 返回处理的消息类型列表
     *
     * @return 消息类型列表
     */
    @Override
    public List<MqttMessageType> getMqttMessageTypes() {
        return MESSAGE_TYPES;
    }

    /**
     * 返回通用消息类型包装
     *
     * @return 通用消息类型包装类
     */
    @Override
    public Class<CommonMessageType> getMessageType() {
        return CommonMessageType.class;
    }

    /**
     * 处理通用控制类消息
     *
     * @param wrapper 消息包装
     * @param session 会话
     * @param view    上下文视图
     */
    @Override
    public void process(MessageWrapper<MqttMessage> wrapper, MqttSession session, ContextView view) {
        ReceiveContext<?> context = view.get(ReceiveContext.class);
        MqttMessage message = wrapper.getMessage();
        switch (message.fixedHeader().messageType()) {
            case PINGREQ:
                session.write(MqttMessageBuilder.pongMessage(), false);
                break;
            case DISCONNECT:
                MqttDisconnectInfo info = MqttDisconnectInfo.from(message);
                byte reasonCode = info.reasonCode();
                Long expiryOverride = info.sessionExpiryOverride();
                // 使用来源连接：迟到的 DISCONNECT 不能关闭 takeover 后的新连接
                MqttConnection source = wrapper.getConnection();
                Connection tcpConnection = source != null ? source.getConnection() : session.getConnection();
                if (info.hasInvalidSessionExpiry(session.getConnectSessionExpiry())) {
                    MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
                    byte protocolError = MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue();
                    MqttProperties diagnostics = ReasonProperties.buildAlways(
                            session.getProtocolVersion(), protocolError & 0xFF, context.getConfiguration());
                    if (source != null) {
                        source.writeAndClose(MqttMessageBuilder.disconnectMessage(protocolError, diagnostics));
                    } else {
                        session.write(MqttMessageBuilder.disconnectMessage(protocolError, diagnostics), false);
                        if (tcpConnection != null) {
                            tcpConnection.dispose();
                        }
                    }
                    return;
                }
                plus.jmqx.broker.mqtt.session.SessionManager sessionManager = context.getSessionManager();
                try {
                    if (sessionManager != null) {
                        // 传入消息入队时的 generation：被接管连接的迟到 DISCONNECT 会在锁内被丢弃
                        sessionManager.disconnect(session, reasonCode, expiryOverride, wrapper.getGeneration());
                    } else {
                        session.setWill(null);
                        session.setWillAt(0);
                    }
                    context.dispatch(d -> d.onDisconnect(DisconnectMessage.builder()
                                    .clientId(session.getClientId())
                                    .username(session.getUsername())
                                    .build())
                            .subscribeOn(contextHolder().getDispatchScheduler())
                            .subscribe());
                } finally {
                    if (tcpConnection != null && !tcpConnection.isDisposed()) {
                        tcpConnection.dispose();
                    }
                }
                break;
            case PUBREC:
                // QoS 2 step 1
                MqttMessageIdVariableHeader header1 = (MqttMessageIdVariableHeader) message.variableHeader();
                Ack ack1 = context.getTimeAckManager().getAck(
                        session.generateId(MqttMessageType.PUBLISH, header1.messageId()));
                Optional.ofNullable(ack1).ifPresent(Ack::stop);
                if (isFailedPubRec(message)) {
                    session.onOutboundAck(header1.messageId(), wrapper.getConnection());
                    break;
                }
                session.writePublishRel(header1.messageId(), wrapper.getConnection());
                break;
            case PUBREL:
                // QoS 2 step 2
                MqttMessageIdVariableHeader header2 = (MqttMessageIdVariableHeader) message.variableHeader();
                MqttSession.Qos2CacheEntry cacheEntry = session.removeQos2CacheEntry(header2.messageId());
                MqttPublishMessage pmsg = cacheEntry == null ? null : cacheEntry.message();
                Long cachedExpiryAt = cacheEntry == null ? null : cacheEntry.expiryAtMillis();
                boolean cached = pmsg != null;
                if (cached) {
                    try {
                        long now = System.currentTimeMillis();
                        PublishProperties parsed = PublishProperties.fromPublish(pmsg, now);
                        PublishProperties publishProperties = cachedExpiryAt != null
                                ? parsed.withExpiryAt(cachedExpiryAt) : parsed;
                        Long expiryAtMillis = publishProperties.expiryAtMillis();
                        if (publishProperties.expired(now)) {
                            MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                        } else {
                            TopicRegistry topicRegistry = context.getTopicRegistry();
                            MessageRegistry messageRegistry = context.getMessageRegistry();
                            Set<SubscribeTopic> subscribeTopics = topicRegistry.getSubscribesByTopic(
                                    pmsg.variableHeader().topicName(), pmsg.fixedHeader().qosLevel());
                            List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                                    subscribeTopics,
                                    Boolean.TRUE.equals(session.getIsCluster()) ? null : session.getClientId(),
                                    pmsg.fixedHeader().qosLevel(),
                                    pmsg.fixedHeader().isRetain());
                            for (SubscriptionDelivery.Delivery delivery : deliveries) {
                                MqttSession target = delivery.session();
                                SessionStatus status = target.getStatus();
                                if (status == SessionStatus.DESTROYED) {
                                    continue;
                                }
                                if (status != SessionStatus.ONLINE) {
                                    PublishProperties targetProperties = publishProperties
                                            .withSubscriptionIdentifiers(
                                                    new ArrayList<>(delivery.identifiers()));
                                    MqttPublishMessage offline = MessageUtils.wrapPublishMessage(pmsg,
                                            delivery.qos(), 0, target.getProtocolVersion(), delivery.retain(),
                                            delivery.extraProperties(), expiryAtMillis, now);
                                    try {
                                        messageRegistry.saveSessionMessage(SessionMessage.of(
                                                target.getClientId(), offline, targetProperties));
                                    } finally {
                                        MessageUtils.safeRelease(offline);
                                    }
                                    continue;
                                }
                                int packetId = delivery.packetId();
                                // plan 时离线会给出 packetId=0；会话可能在 plan 后恢复为 ONLINE，
                                // 此时必须补分配报文标识，否则 QoS>0 消息会被发送层丢弃。
                                if (delivery.qos().value() > 0 && packetId <= 0) {
                                    packetId = target.generateMessageId();
                                    if (packetId < 0) {
                                        continue;
                                    }
                                }
                                target.write(MessageUtils.wrapPublishMessage(pmsg, delivery.qos(), packetId,
                                        target.getProtocolVersion(), delivery.retain(),
                                        delivery.extraProperties(), expiryAtMillis, now),
                                        delivery.qos().value() > 0);
                            }
                            context.getSharedSubscriptionDispatcher().dispatch(
                                    pmsg, session, publishProperties, expiryAtMillis, false);
                        }
                        Optional.ofNullable(context.getTimeAckManager().getAck(
                                session.generateId(MqttMessageType.PUBREC, header2.messageId())))
                                .ifPresent(Ack::stop);
                    } catch (Exception e) {
                        log.error("PUBREL fan-out failed clientId={} packetId={}",
                                session.getClientId(), header2.messageId(), e);
                    } finally {
                        MessageUtils.safeRelease(pmsg);
                    }
                }
                // 恢复 3c3c2f2 之前的顺序：先完成扇出，再回 PUBCOMP。
                if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
                    byte pubCompCode = pubCompReasonCode(cached);
                    MqttProperties diagnostics = ReasonProperties.build(wrapper.getConnection(),
                            session.getProtocolVersion(), pubCompCode, context.getConfiguration());
                    session.write(MqttMessageBuilder.publishCompMessage(
                            header2.messageId(), pubCompCode, diagnostics), false);
                } else {
                    session.write(MqttMessageBuilder.publishCompMessage(header2.messageId()), false);
                }
                MqttConnection pubrelSource = wrapper.getConnection();
                if (cached && pubrelSource != null) {
                    pubrelSource.releaseInbound(header2.messageId());
                }
                break;
            case PUBCOMP:
                // QoS 2 step 3
                MqttMessageIdVariableHeader header3 = (MqttMessageIdVariableHeader) message.variableHeader();
                Ack ack3 = context.getTimeAckManager().getAck(
                        session.generateId(MqttMessageType.PUBREL, header3.messageId()));
                Optional.ofNullable(ack3).ifPresent(Ack::stop);
                session.onOutboundAck(header3.messageId(), wrapper.getConnection());
                break;
            case PINGRESP:
            default:
                break;
        }
    }

    /**
     * PUBCOMP 原因码
     *
     * @param cached 是否存在 PUBREL 对应的 QoS2 缓存
     * @return 0x00=成功，0x92=packetId 不存在
     */
    static byte pubCompReasonCode(boolean cached) {
        return cached
                ? MqttReasonCodes.PubComp.SUCCESS.byteValue()
                : MqttReasonCodes.PubComp.PACKET_IDENTIFIER_NOT_FOUND.byteValue();
    }

    /**
     * 判断 PUBREC 是否为失败原因码
     *
     * @param message PUBREC
     * @return reason code >= 0x80
     */
    static boolean isFailedPubRec(io.netty.handler.codec.mqtt.MqttMessage message) {
        if (message.variableHeader() instanceof io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader reply) {
            return (reply.reasonCode() & 0xFF) >= 0x80;
        }
        return false;
    }

}
