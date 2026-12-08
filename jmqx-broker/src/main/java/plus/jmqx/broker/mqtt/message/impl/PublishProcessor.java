package plus.jmqx.broker.mqtt.message.impl;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.acl.AclAction;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import plus.jmqx.broker.config.Configuration;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.HeapMqttMessage;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import plus.jmqx.broker.mqtt.message.PublishProperties;
import plus.jmqx.broker.mqtt.message.ReasonProperties;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.message.SubscriptionDelivery;
import plus.jmqx.broker.mqtt.message.dispatch.PublishMessage;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.Event;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;
import reactor.util.context.ContextView;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * PUBLISH 消息流程处理
 *
 * @author maxid
 * @since 2025/4/9 16:30
 */
@Slf4j
public class PublishProcessor extends NamespceMessageProcessor<MqttPublishMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    static {
        MESSAGE_TYPES.add(MqttMessageType.PUBLISH);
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
     * 返回发布消息类型包装
     *
     * @return 发布消息类型包装类
     */
    @Override
    public Class<PublishMessageType> getMessageType() {
        return PublishMessageType.class;
    }

    /**
     * 处理发布消息主流程
     *
     * @param wrapper 消息包装
     * @param session 会话
     * @param view    上下文视图
     */
    @Override
    public void process(MessageWrapper<MqttPublishMessage> wrapper, MqttSession session, ContextView view) {
        ReceiveContext<?> context = view.get(ReceiveContext.class);
        try {
            MetricsManagerHolder.get().incrementPublishedMessages();
            MqttPublishMessage message = wrapper.getMessage();
            MqttPublishVariableHeader header = message.variableHeader();
            MqttConnection source = wrapper.getConnection();
            boolean external = source != null && !Boolean.TRUE.equals(session.getIsCluster());

            if (external) {
                // Subscription Identifier 只允许服务端下发，客户端 PUBLISH 携带即为协议错误
                if (source.isV5() && hasSubscriptionIdentifier(message)) {
                    MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
                    closeWithDiagnostics(source, session,
                            MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue(),
                            context.getConfiguration());
                    return;
                }
                // Response Topic 不得为空或包含通配符；非法时按 Topic Name Invalid 处理
                if (rejectInvalidResponseTopic(source, session, message, context.getConfiguration())) {
                    return;
                }
                int qos = message.fixedHeader().qosLevel().value();
                if (qos > source.getMaximumQos()) {
                    MetricsManagerHolder.get().recordDroppedMessage("qos_not_supported");
                    closeWithDiagnostics(source, session,
                            MqttReasonCodes.Disconnect.QOS_NOT_SUPPORTED.byteValue(),
                            context.getConfiguration());
                    return;
                }
                int packetId = header.packetId();
                if (isQos2Duplicate(session, message.fixedHeader().qosLevel(), packetId)) {
                    session.write(MqttMessageBuilder.publishRecMessage(packetId), false);
                    return;
                }
                MqttConnection.InboundQuota quota = source.isV5() && qos > 0
                        ? source.tryAcquireInbound(packetId) : MqttConnection.InboundQuota.ACQUIRED;
                if (quota == MqttConnection.InboundQuota.DUPLICATE) {
                    // 原在途报文会完成 ACK；此处抢先回成功会在 ACL 慢路径下导致 QoS2 丢消息
                    MetricsManagerHolder.get().recordDroppedMessage("inbound_duplicate_inflight");
                    return;
                }
                if (quota == MqttConnection.InboundQuota.EXCEEDED) {
                    MetricsManagerHolder.get().recordDroppedMessage("receive_maximum_exceeded");
                    closeWithDiagnostics(source, session,
                            MqttReasonCodes.Disconnect.RECEIVE_MAXIMUM_EXCEEDED.byteValue(),
                            context.getConfiguration());
                    return;
                }
            }

            try {
                processAcl(wrapper, session, context, source, message, header);
            } catch (Exception e) {
                log.error("error ", e);
                releaseInboundIfNotCached(session, source,
                        message.fixedHeader().qosLevel(), header.packetId());
            }
        } catch (Exception e) {
            log.error("error ", e);
        }
    }

    /**
     * 判断 PUBLISH 是否携带客户端注入的 Subscription Identifier
     *
     * @param message 发布消息
     * @return 是否携带
     */
    static boolean hasSubscriptionIdentifier(MqttPublishMessage message) {
        MqttPublishVariableHeader header = message.variableHeader();
        if (header == null || header.properties() == null) {
            return false;
        }
        return !header.properties()
                .getProperties(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()).isEmpty();
    }

    /**
     * 判断 Response Topic 是否非法（空或包含通配符）
     *
     * @param message 发布消息
     * @return 是否非法
     */
    static boolean hasInvalidResponseTopic(MqttPublishMessage message) {
        MqttPublishVariableHeader header = message.variableHeader();
        if (header == null || header.properties() == null) {
            return false;
        }
        String responseTopic = MqttPropertiesUtils.getString(header.properties(),
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC);
        return responseTopic != null
                && (responseTopic.isEmpty()
                || responseTopic.indexOf('+') >= 0 || responseTopic.indexOf('#') >= 0);
    }

    /**
     * 主动 DISCONNECT 关闭连接并附带诊断属性（不受 Request Problem Information 抑制）
     *
     * @param source     来源连接
     * @param session    会话
     * @param reasonCode DISCONNECT reason code
     * @param config     配置
     */
    private static void closeWithDiagnostics(MqttConnection source, MqttSession session,
                                             byte reasonCode, Configuration config) {
        if (source == null) {
            return;
        }
        MqttProperties diagnostics = ReasonProperties.buildAlways(
                session.getProtocolVersion(), reasonCode & 0xFF, config);
        source.closeWithDisconnect(reasonCode, diagnostics);
    }

    /**
     * 拒绝非法 Response Topic：v5 QoS0 断开连接，QoS1/2 回 Topic Name Invalid
     *
     * @param source  来源连接
     * @param session 会话
     * @param message 发布消息
     * @param config  配置
     * @return 是否已拒绝
     */
    static boolean rejectInvalidResponseTopic(MqttConnection source, MqttSession session,
                                              MqttPublishMessage message, Configuration config) {
        if (!source.isV5() || !hasInvalidResponseTopic(message)) {
            return false;
        }
        MetricsManagerHolder.get().recordDroppedMessage("topic_name_invalid");
        int qos = message.fixedHeader().qosLevel().value();
        int packetId = message.variableHeader().packetId();
        if (qos == 0) {
            closeWithDiagnostics(source, session,
                    MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue(), config);
        } else {
            byte reasonCode = MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue();
            MqttProperties diagnostics = ReasonProperties.build(source, session.getProtocolVersion(),
                    reasonCode, config);
            session.write(qos == 1
                    ? MqttMessageBuilder.publishAckMessage(packetId, reasonCode, diagnostics)
                    : MqttMessageBuilder.publishRecMessage(packetId, reasonCode, diagnostics), false);
        }
        return true;
    }

    /**
     * 判断是否为重复 QoS2 PUBLISH
     *
     * @param session  会话
     * @param qos      QoS
     * @param packetId 报文标识
     * @return 是否重复
     */
    static boolean isQos2Duplicate(MqttSession session, MqttQoS qos, int packetId) {
        return qos == MqttQoS.EXACTLY_ONCE && session.existQos2Msg(packetId);
    }

    /**
     * PUBACK/PUBREC 成功路径原因码
     *
     * @param matchCount 匹配订阅数
     * @return 0x10=无匹配订阅，0x00=有匹配
     */
    static byte publishSuccessReasonCode(int matchCount) {
        return matchCount == 0
                ? MqttReasonCodes.PubAck.NO_MATCHING_SUBSCRIBERS.byteValue()
                : MqttReasonCodes.PubAck.SUCCESS.byteValue();
    }

    /**
     * 构造 v5 成功/失败 PUBACK 或 PUBREC；v3 使用无原因码旧形态
     */
    private static MqttMessage publishReply(MqttSession session, MqttQoS qos, int packetId,
                                            byte reasonCode, MqttProperties diagnostics) {
        if (session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()) {
            return qos == MqttQoS.AT_LEAST_ONCE
                    ? MqttMessageBuilder.publishAckMessage(packetId)
                    : MqttMessageBuilder.publishRecMessage(packetId);
        }
        return qos == MqttQoS.AT_LEAST_ONCE
                ? MqttMessageBuilder.publishAckMessage(packetId, reasonCode, diagnostics)
                : MqttMessageBuilder.publishRecMessage(packetId, reasonCode, diagnostics);
    }

    /**
     * ACL 校验：可能阻塞的 ACL 卸载到独立线程池，完成后回流 jmqx-publish
     *
     * @param wrapper 消息包装
     * @param session 会话
     * @param context 接收上下文
     * @param source  来源连接
     * @param message 发布消息
     * @param header  可变头
     */
    private void processAcl(MessageWrapper<MqttPublishMessage> wrapper, MqttSession session,
                            ReceiveContext<?> context, MqttConnection source,
                            MqttPublishMessage message, MqttPublishVariableHeader header) {
        if (!Boolean.TRUE.equals(session.getIsCluster())) {
            if (!context.getAclExecutor().requiresOffload()) {
                if (!context.getAclExecutor().checkInline(session, header.topicName(), AclAction.PUBLISH)) {
                    rejectPublish(session, source, message, context.getConfiguration());
                    log.debug("mqtt【{}】publish topic 【{}】 acl not authorized ",
                            session.getConnection(), header.topicName());
                    return;
                }
                try {
                    processAuthorized(wrapper, session, context, source, message, header);
                } catch (Exception e) {
                    log.error("error ", e);
                    releaseInboundIfNotCached(session, source,
                            message.fixedHeader().qosLevel(), header.packetId());
                }
                return;
            }
            Object payload = message.payload();
            if (payload instanceof ByteBuf buf) {
                // 对抗 process 返回后 channel/dispatcher 释放 payload，保证 ACL 回调时仍可读
                buf.retain();
            }
            context.getAclExecutor().check(session, header.topicName(), AclAction.PUBLISH)
                    .whenComplete((passed, ex) -> scheduleOnPublish(() -> {
                        try {
                            if (!Boolean.TRUE.equals(passed)) {
                                rejectPublish(session, source, message, context.getConfiguration());
                                log.debug("mqtt【{}】publish topic 【{}】 acl not authorized ",
                                        session.getConnection(), header.topicName());
                                return;
                            }
                            processAuthorized(wrapper, session, context, source, message, header);
                        } catch (Exception e) {
                            log.error("error ", e);
                            releaseInboundIfNotCached(session, source,
                                    message.fixedHeader().qosLevel(), header.packetId());
                        } finally {
                            if (payload instanceof ByteBuf buf) {
                                buf.release();
                            }
                        }
                    }));
            return;
        }
        processAuthorized(wrapper, session, context, source, message, header);
    }

    /**
     * ACL 拒绝发布：v5 回拒绝原因码并释放入站配额
     *
     * @param session 会话
     * @param source  来源连接
     * @param message 发布消息
     * @param config  配置
     */
    private void rejectPublish(MqttSession session, MqttConnection source,
                               MqttPublishMessage message, Configuration config) {
        MqttQoS qos = message.fixedHeader().qosLevel();
        int packetId = message.variableHeader().packetId();
        sendRejectAck(session, source, qos, packetId, config);
        releaseInbound(source, qos, packetId);
    }

    /**
     * 释放入站配额（无配额或 QoS0 时为空操作，重复释放安全）
     *
     * @param source   来源连接
     * @param qos      QoS
     * @param packetId 报文标识
     */
    private static void releaseInbound(MqttConnection source, MqttQoS qos, int packetId) {
        if (source != null && qos.value() > 0) {
            source.releaseInbound(packetId);
        }
    }

    /**
     * 异常/拒绝路径释放入站配额；QoS2 已缓存时保留配额等待 PUBREL
     *
     * @param session  会话
     * @param source   来源连接
     * @param qos      QoS
     * @param packetId 报文标识
     */
    static void releaseInboundIfNotCached(MqttSession session, MqttConnection source,
                                          MqttQoS qos, int packetId) {
        if (source == null || qos.value() == 0) {
            return;
        }
        if (qos == MqttQoS.EXACTLY_ONCE && session.existQos2Msg(packetId)) {
            return;
        }
        source.releaseInbound(packetId);
    }

    /**
     * ACL 通过后的发布处理
     *
     * @param wrapper 消息包装
     * @param session 会话
     * @param context 接收上下文
     * @param source  来源连接
     * @param message 发布消息
     * @param header  可变头
     */
    private void processAuthorized(MessageWrapper<MqttPublishMessage> wrapper,
                                   MqttSession session,
                                   ReceiveContext<?> context,
                                   MqttConnection source,
                                   MqttPublishMessage message,
                                   MqttPublishVariableHeader header) {
        long receivedAt = wrapper.getTimestamp() > 0 ? wrapper.getTimestamp() : System.currentTimeMillis();
        PublishProperties publishProperties = PublishProperties.fromPublish(message, receivedAt);
        Long expiryAtMillis = publishProperties.expiryAtMillis();
        // === 定向投递分支：平台向指定 clientId 设备下发消息 ===
        String clientId = wrapper.getClientId();
        if (clientId != null) {
            spreadCluster(wrapper, message, session, context, publishProperties);
            send(clientId, Boolean.TRUE.equals(session.getIsCluster()) ? null : session.getClientId(),
                    message, context, publishProperties, expiryAtMillis);
            return;
        }

        TopicRegistry topicRegistry = context.getTopicRegistry();
        MessageRegistry messageRegistry = context.getMessageRegistry();
        // 集群节点消息仅在本地投递；服务端 API（ClusterSession + clustered=false）仍需扩散
        if (Boolean.TRUE.equals(session.getIsCluster())) {
            if (wrapper.getSharedGroup() != null) {
                context.getSharedSubscriptionDispatcher().deliverLocal(
                        wrapper.getSharedGroup().key(), message, publishProperties, expiryAtMillis);
                return;
            }
            Set<SubscribeTopic> topics = topicRegistry.getSubscribesByTopic(
                    header.topicName(), message.fixedHeader().qosLevel());
            acceptPublish(wrapper, message, session, context, publishProperties);
            spreadCluster(wrapper, message, session, context, publishProperties);
            context.getSharedSubscriptionDispatcher().dispatch(
                    message, session, publishProperties, expiryAtMillis,
                    Boolean.TRUE.equals(wrapper.getClustered()));
            send(topics, null, message, messageRegistry, publishProperties, expiryAtMillis);
            return;
        }
        Set<SubscribeTopic> topics = topicRegistry.getSubscribesByTopic(
                header.topicName(), message.fixedHeader().qosLevel());
        // MQTT QoS 处理
        MqttQoS qos = message.fixedHeader().qosLevel();
        switch (qos) {
            case AT_LEAST_ONCE:
                acceptPublish(wrapper, message, session, context, publishProperties);
                spreadCluster(wrapper, message, session, context, publishProperties);
                // 恢复 3c3c2f2 之前的行为：先完成扇出，再回 PUBACK；
                // 与 EMQX 等 Broker 的"路由后确认"语义一致，避免 ACK 先于消息路由。
                send(topics, session.getClientId(),
                        message, messageRegistry, publishProperties, expiryAtMillis);
                int sharedGroupCount = context.getSharedSubscriptionDispatcher().dispatch(
                        message, session, publishProperties, expiryAtMillis, false);
                session.write(publishReply(session, qos, header.packetId(),
                        publishSuccessReasonCode(topics.size() + sharedGroupCount),
                        MqttProperties.NO_PROPERTIES), false);
                releaseInbound(source, qos, header.packetId());
                return;
            case EXACTLY_ONCE:
                if (!session.cacheQos2Msg(header.packetId(), MessageUtils.wrapPublishMessage(
                        message, qos, 0, session.getProtocolVersion(),
                        message.fixedHeader().isRetain(), null),
                        expiryAtMillis)) {
                    // 配额拒绝：不得触发本地副作用或集群扩散
                    MetricsManagerHolder.get().recordDroppedMessage("qos2_quota_exceeded");
                    if (source != null
                            && session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
                        byte reasonCode = MqttReasonCodes.PubRec.QUOTA_EXCEEDED.byteValue();
                        MqttProperties diagnostics = ReasonProperties.build(source,
                                session.getProtocolVersion(), reasonCode,
                                context.getConfiguration());
                        session.write(publishReply(session, qos, header.packetId(),
                                reasonCode, diagnostics), false);
                    }
                    releaseInbound(source, qos, header.packetId());
                    return;
                }
                acceptPublish(wrapper, message, session, context, publishProperties);
                spreadCluster(wrapper, message, session, context, publishProperties);
                int sharedMatchCount = context.getSharedSubscriptionDispatcher()
                        .countMatches(header.topicName());
                // QoS2 配额在 PUBREL/PUBCOMP 路径释放
                session.write(publishReply(session, qos, header.packetId(),
                        publishSuccessReasonCode(topics.size() + sharedMatchCount),
                        MqttProperties.NO_PROPERTIES), false);
                return;
            default:
                acceptPublish(wrapper, message, session, context, publishProperties);
                spreadCluster(wrapper, message, session, context, publishProperties);
                send(topics, session.getClientId(),
                        message, messageRegistry, publishProperties, expiryAtMillis);
                context.getSharedSubscriptionDispatcher().dispatch(
                        message, session, publishProperties, expiryAtMillis, false);
                return;
        }
    }

    /**
     * 集群扩散：仅在协议校验、ACL 与 QoS2 配额校验通过后调用
     *
     * @param wrapper           消息包装
     * @param message           发布消息
     * @param session           会话
     * @param context           接收上下文
     * @param publishProperties 可持久化发布属性
     */
    private void spreadCluster(MessageWrapper<MqttPublishMessage> wrapper, MqttPublishMessage message,
                               MqttSession session, ReceiveContext<?> context,
                               PublishProperties publishProperties) {
        // 仅真正的集群来源（ClusterReceiver 置 clustered=true）不再二次扩散；
        // 服务端 API 使用 ClusterSession 但 clustered=false，仍需扩散到其他节点。
        if (Boolean.TRUE.equals(wrapper.getClustered())) {
            return;
        }
        if (!context.getConfiguration().getClusterConfig().isEnabled()) {
            return;
        }
        long timestamp = wrapper.getTimestamp() > 0 ? wrapper.getTimestamp() : System.currentTimeMillis();
        MqttPublishVariableHeader header = message.variableHeader();
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(timestamp)
                .clientId(session.getClientId())
                .message(JacksonUtil.dynamic(new String(
                        MessageUtils.copyReleaseByteBuf(message.payload()), StandardCharsets.UTF_8)))
                .topic(header.topicName())
                .retain(message.fixedHeader().isRetain())
                .qos(message.fixedHeader().qosLevel().value())
                .properties(publishProperties.withSubscriptionIdentifiers(List.of()))
                .build();
        ClusterMessage.ClusterEvent event = ClusterMessage.ClusterEvent.PUBLISH;
        if (wrapper.getClientId() != null) {
            event = ClusterMessage.ClusterEvent.PUBLISH_TARGET;
            heap.setClientId(wrapper.getClientId());
        }
        SchedulerTasks.subscribeOnCluster(
                        NamespaceContextHolder.get(
                                context.getConfiguration().getClusterConfig().getNamespace(),
                                context.getConfiguration().getClusterConfig().getNode()),
                        context.getClusterRegistry().spreadPublishMessage(new ClusterMessage(heap, event)))
                .subscribe();
    }

    /**
     * 接受发布后的本地副作用：onPublish 回调与保留消息写入
     *
     * @param wrapper           消息包装
     * @param message           发布消息
     * @param session           会话
     * @param context           接收上下文
     * @param publishProperties 可持久化发布属性
     */
    private void acceptPublish(MessageWrapper<MqttPublishMessage> wrapper, MqttPublishMessage message,
                               MqttSession session, ReceiveContext<?> context,
                               PublishProperties publishProperties) {
        String topicName = message.variableHeader().topicName();
        if (!Boolean.TRUE.equals(wrapper.getClustered())
                && !Event.CONNECT.topicName().equals(topicName)
                && !Event.CLOSE.topicName().equals(topicName)) {
            context.dispatch(d -> d.onPublish(PublishMessage.builder()
                            .clientId(session.getClientId())
                            .username(session.getUsername())
                            .topic(topicName)
                            .payload(MessageUtils.copyReleaseByteBuf(message.payload()))
                            .build())
                    .subscribeOn(contextHolder().getDispatchScheduler())
                    .subscribe());
        }
        if (message.fixedHeader().isRetain()) {
            context.getMessageRegistry().saveRetainMessage(RetainMessage.of(message, publishProperties));
        }
    }

    /**
     * 定向投递：目标设备须已订阅该主题，才写入 Session（符合 MQTT 订阅语义）
     *
     * @param clientId          目标设备 clientId
     * @param publisherClientId 发布者 clientId，可空
     * @param message           MQTT 发布消息
     * @param context           接收上下文
     * @param publishProperties 可持久化发布属性
     * @param expiryAtMillis    绝对过期时间，可空
     */
    private void send(String clientId, String publisherClientId, MqttPublishMessage message,
                      ReceiveContext<?> context, PublishProperties publishProperties,
                      Long expiryAtMillis) {
        MqttSession session = context.getSessionRegistry().get(clientId);
        if (session == null || !session.active()) {
            return;
        }
        Set<SubscribeTopic> matches = context.getTopicRegistry()
                .getSubscribesByTopic(message.variableHeader().topicName(),
                        message.fixedHeader().qosLevel())
                .stream()
                .filter(t -> clientId.equals(t.getSession().getClientId()))
                .collect(Collectors.toSet());
        send(matches, publisherClientId, message, context.getMessageRegistry(), publishProperties, expiryAtMillis);
    }

    /**
     * MQTT V5 时发送拒绝确认消息
     *
     * @param session  会话
     * @param source   来源连接
     * @param qos      QoS
     * @param packetId 消息ID
     * @param config   配置
     */
    private void sendRejectAck(MqttSession session, MqttConnection source,
                               MqttQoS qos, int packetId, Configuration config) {
        if (session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()
                || qos == MqttQoS.AT_MOST_ONCE) {
            return;
        }
        byte reasonCode = MqttReasonCodes.PubAck.NOT_AUTHORIZED.byteValue();
        MqttProperties diagnostics = ReasonProperties.build(source,
                session.getProtocolVersion(), reasonCode, config);
        session.write(publishReply(session, qos, packetId, reasonCode, diagnostics), false);
    }

    /**
     * 将消息发送给匹配的订阅者
     *
     * @param subscribeTopics   订阅集合
     * @param publisherClientId 发布者 clientId，可空
     * @param message           发布消息
     * @param messageRegistry   消息注册中心
     * @param publishProperties 可持久化发布属性
     * @param expiryAtMillis    绝对过期时间，可空
     */
    private void send(Set<SubscribeTopic> subscribeTopics, String publisherClientId,
                      MqttPublishMessage message, MessageRegistry messageRegistry,
                      PublishProperties publishProperties, Long expiryAtMillis) {
        if (subscribeTopics.isEmpty()) {
            return;
        }
        long now = System.currentTimeMillis();
        if (expiryAtMillis != null && expiryAtMillis <= now) {
            MetricsManagerHolder.get().recordDroppedMessage("message_expired");
            return;
        }
        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                subscribeTopics, publisherClientId, message.fixedHeader().qosLevel(),
                message.fixedHeader().isRetain());
        for (SubscriptionDelivery.Delivery delivery : deliveries) {
            MqttSession target = delivery.session();
            SessionStatus status = target.getStatus();
            if (status == SessionStatus.DESTROYED) {
                continue;
            }
            if (status != SessionStatus.ONLINE) {
                PublishProperties targetProperties = publishProperties.withSubscriptionIdentifiers(
                        new ArrayList<>(delivery.identifiers()));
                MqttPublishMessage offline = MessageUtils.wrapPublishMessage(message, delivery.qos(), 0,
                        target.getProtocolVersion(), delivery.retain(), delivery.extraProperties(),
                        expiryAtMillis, now);
                try {
                    messageRegistry.saveSessionMessage(
                            SessionMessage.of(target.getClientId(), offline, targetProperties));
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
            MqttPublishMessage publish = MessageUtils.wrapPublishMessage(message, delivery.qos(),
                    packetId, target.getProtocolVersion(), delivery.retain(),
                    delivery.extraProperties(), expiryAtMillis, now);
            target.write(publish, delivery.qos().value() > 0);
        }
    }

}
