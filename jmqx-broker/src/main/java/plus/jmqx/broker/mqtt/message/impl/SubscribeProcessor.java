package plus.jmqx.broker.mqtt.message.impl;

import cn.hutool.core.collection.CollUtil;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.acl.AclAction;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import plus.jmqx.broker.mqtt.message.SubscribeTopicMessage;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_UNSPECIFIED_ERROR;

/**
 * SUBSCRIBE 消息流程处理
 *
 * @author maxid
 * @since 2025/4/9 16:31
 */
@Slf4j
public class SubscribeProcessor extends NamespceMessageProcessor<MqttSubscribeMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    static {
        MESSAGE_TYPES.add(MqttMessageType.SUBSCRIBE);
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
     * 返回订阅消息类型包装
     *
     * @return 订阅消息类型包装类
     */
    @Override
    public Class<SubscribeMessageType> getMessageType() {
        return SubscribeMessageType.class;
    }

    /**
     * 处理订阅消息并注册订阅关系
     *
     * @param wrapper 消息包装
     * @param session 会话
     * @param view    上下文视图
     */
    @Override
    public void process(MessageWrapper<MqttSubscribeMessage> wrapper, MqttSession session, ContextView view) {
        MqttSubscribeMessage message = wrapper.getMessage();
        MetricsManagerHolder.get().incrementSubscribeEvents();
        ReceiveContext<?> context = view.get(ReceiveContext.class);
        TopicRegistry topicRegistry = context.getTopicRegistry();
        MessageRegistry messageRegistry = context.getMessageRegistry();
        AclManager aclManager = context.getAclManager();
        int denyReasonCode = session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()
                ? CONNECTION_REFUSED_NOT_AUTHORIZED_5.byteValue() : CONNECTION_REFUSED_UNSPECIFIED_ERROR.byteValue();
        final int subscriptionLimit;
        if (context.getConfiguration() instanceof MqttConfiguration mqttCfg
                && mqttCfg.getMaxTopicSubscriptions() != null && mqttCfg.getMaxTopicSubscriptions() > 0) {
            subscriptionLimit = mqttCfg.getMaxTopicSubscriptions();
        } else {
            subscriptionLimit = 0;
        }
        // 提前拷贝订阅列表，避免异步 ACL 完成后依赖可能已释放的报文对象
        List<MqttTopicSubscription> subscriptions = new ArrayList<>(message.payload().topicSubscriptions());
        int messageId = message.variableHeader().messageId();
        int existingTopicCount = session.subscriptionCount();

        MqttConnection connection = session.getMqttConnection();
        int maximumQos = connection != null
                ? connection.getMaximumQos() : ServerCapabilities.defaults().maximumQos();
        // 使用 dispatcher 入队时快照并被其校验过的 generation，避免重新读取时放宽窗口
        long expectedGeneration = wrapper.getGeneration();

        context.getAclExecutor().supply(
                () -> evaluateSubscriptions(aclManager, session, subscriptions, subscriptionLimit,
                        existingTopicCount, denyReasonCode, maximumQos),
                emptyResult(subscriptions.size(), denyReasonCode),
                session.getClientId()
        ).whenComplete((result, ex) -> {
            Runnable apply = () -> {
                SubscribeAclResult aclResult = result == null
                        ? emptyResult(subscriptions.size(), denyReasonCode) : result;
                applySubscribeResult(context, session, topicRegistry, messageRegistry, subscriptions, messageId,
                        expectedGeneration, aclResult);
            };
            // 非阻塞 ACL：supply 已在当前（control）线程完成，直接应用，避免再 schedule 一次
            if (!context.getAclExecutor().requiresOffload()) {
                apply.run();
            } else {
                scheduleOnControl(apply);
            }
        });
    }

    SubscribeAclResult evaluateSubscriptions(AclManager aclManager,
                                             MqttSession session,
                                             List<MqttTopicSubscription> subscriptions,
                                             int subscriptionLimit,
                                             int existingTopicCount,
                                             int denyReasonCode,
                                             int maximumQos) {
        Set<SubscribeTopic> topics = new LinkedHashSet<>();
        List<Integer> reasonCodes = new ArrayList<>(subscriptions.size());
        int addedCount = 0;
        for (MqttTopicSubscription subscription : subscriptions) {
            if (subscriptionLimit > 0 && existingTopicCount + addedCount >= subscriptionLimit) {
                log.warn("max subscriptions ({}) reached for [{}]", subscriptionLimit, session.getClientId());
                reasonCodes.add(denyReasonCode);
                continue;
            }
            int granted = grantedQos(subscription.qualityOfService().value(), maximumQos);
            SubscribeTopic topic = new SubscribeTopic(subscription.topicFilter(), MqttQoS.valueOf(granted), session);
            if (aclManager.check(session, topic.getTopicFilter(), AclAction.SUBSCRIBE)) {
                topics.add(topic);
                addedCount++;
                reasonCodes.add(granted);
            } else {
                reasonCodes.add(denyReasonCode);
            }
        }
        return new SubscribeAclResult(topics, reasonCodes);
    }

    private void applySubscribeResult(ReceiveContext<?> context,
                                      MqttSession session,
                                      TopicRegistry topicRegistry,
                                      MessageRegistry messageRegistry,
                                      List<MqttTopicSubscription> subscriptions,
                                      int messageId,
                                      long expectedGeneration,
                                      SubscribeAclResult result) {
        // 异步 ACL 完成时会话可能已被接管/销毁，late apply 不得重新填充索引或注册表
        if (!canApplySubscribe(session, expectedGeneration)) {
            return;
        }
        Set<SubscribeTopic> topics = result.topics();
        if (CollUtil.isNotEmpty(topics)) {
            // 先写会话索引再写 registry：并发 fan-out 不得看到“有注册项、无索引项”的状态
            Map<String, Subscription> previous = new HashMap<>();
            for (SubscribeTopic topic : topics) {
                previous.put(topic.getTopicFilter(), session.putSubscription(
                        new Subscription(topic.getTopicFilter(), topic.getQoS(), false, false,
                                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null)));
            }
            topicRegistry.registrySubscribesTopic(topics);
            // 注册表写入后再次校验；失败则补偿回滚，避免已销毁会话的 registry 项泄漏
            if (!canApplySubscribe(session, expectedGeneration)) {
                rollbackSubscribe(session, topicRegistry, topics, previous);
                return;
            }
            clusterSubscribe(context, topics);
            for (int i = 0; i < subscriptions.size(); i++) {
                if (i < result.reasonCodes().size()) {
                    int reasonCode = result.reasonCodes().get(i);
                    if (isGrantedReasonCode(reasonCode)) {
                        loadRetainMessage(messageRegistry, session, subscriptions.get(i),
                                MqttQoS.valueOf(reasonCode));
                    }
                }
            }
        }
        session.write(MqttMessageBuilder.subAckMessage(messageId, result.reasonCodes()), false);
    }

    /**
     * 判断异步订阅结果是否仍可应用到当前会话
     *
     * @param session            会话
     * @param expectedGeneration 发起订阅时的会话 generation
     * @return 会话未销毁且 generation 未变化时返回 true
     */
    static boolean canApplySubscribe(MqttSession session, long expectedGeneration) {
        return session.getStatus() != SessionStatus.DESTROYED
                && session.getGeneration() == expectedGeneration;
    }

    /**
     * 订阅应用失败时补偿回滚会话索引与 registry
     * <p>
     * 未销毁且存在旧订阅时恢复旧订阅（registry 中原条目本就存在，无需改动）；
     * 已销毁或无旧订阅时同时移除 registry 条目与会话索引。
     *
     * @param session       会话
     * @param topicRegistry 主题注册中心
     * @param topics        本次尝试注册的订阅
     * @param previous      各 filter 在本次写入前的旧订阅（可能为 null）
     */
    static void rollbackSubscribe(MqttSession session, TopicRegistry topicRegistry,
                                  Set<SubscribeTopic> topics, Map<String, Subscription> previous) {
        boolean destroyed = session.getStatus() == SessionStatus.DESTROYED;
        for (SubscribeTopic topic : topics) {
            Subscription old = previous.get(topic.getTopicFilter());
            if (!destroyed && old != null) {
                session.putSubscription(old);
                continue;
            }
            topicRegistry.removeSubscribeTopic(topic);
            session.removeSubscription(topic.getTopicFilter());
        }
    }

    private static SubscribeAclResult emptyResult(int size, int denyReasonCode) {
        List<Integer> reasonCodes = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            reasonCodes.add(denyReasonCode);
        }
        return new SubscribeAclResult(Set.of(), reasonCodes);
    }

    private void clusterSubscribe(ReceiveContext<?> context, Set<SubscribeTopic> topics) {
        ClusterRegistry registry = context.getClusterRegistry();
        if (registry == null) {
            return;
        }
        MqttConfiguration.ClusterConfig config = context.getConfiguration().getClusterConfig();
        if (config == null || !config.isEnabled()) {
            return;
        }
        String nodeId = config.getClusterId();
        for (SubscribeTopic topic : topics) {
            SubscribeTopicMessage stm = new SubscribeTopicMessage(nodeId, topic.getTopicFilter(), true);
            SchedulerTasks.subscribeOnCluster(contextHolder(),
                            registry.spreadPublishMessage(new ClusterMessage(stm, ClusterMessage.ClusterEvent.SUBSCRIBE)))
                    .subscribe();
        }
    }

    /**
     * 下发匹配的保留消息
     *
     * @param messageRegistry 消息注册中心
     * @param session         会话
     * @param subscription    订阅信息
     * @param grantedQos      授予 QoS
     */
    private void loadRetainMessage(MessageRegistry messageRegistry, MqttSession session,
                                   MqttTopicSubscription subscription, MqttQoS grantedQos) {
        String topic = subscription.topicFilter();
        messageRegistry.getRetainMessage(topic).forEach(msg -> {
            int deliveryQos = Math.min(grantedQos.value(), msg.getQos());
            session.write(msg.toPublishMessage(session, deliveryQos), deliveryQos > 0);
        });
    }

    record SubscribeAclResult(Set<SubscribeTopic> topics, List<Integer> reasonCodes) {
    }

    /**
     * 计算 SUBACK 授予 QoS
     *
     * @param requested  请求 QoS
     * @param maximumQos 服务端上限
     * @return 授予 QoS
     */
    static int grantedQos(int requested, int maximumQos) {
        return Math.min(requested, maximumQos);
    }

    /**
     * 判断 SUBACK reason code 是否为成功授予（0/1/2）
     *
     * @param reasonCode reason code（拒绝码为字节符号扩展后的负值）
     * @return 是否授予成功
     */
    static boolean isGrantedReasonCode(int reasonCode) {
        return reasonCode >= 0 && reasonCode <= 2;
    }

}
