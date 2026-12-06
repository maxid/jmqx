package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttUnsubscribeMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import plus.jmqx.broker.mqtt.message.SubscribeTopicMessage;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry.SharedKey;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.List;

/**
 * UNSUBSCRIBE 消息流程处理
 *
 * @author maxid
 * @since 2025/4/9 16:33
 */
public class UnsubscribeProcessor extends NamespceMessageProcessor<MqttUnsubscribeMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    static {
        MESSAGE_TYPES.add(MqttMessageType.UNSUBSCRIBE);
    }

    @Override
    public List<MqttMessageType> getMqttMessageTypes() {
        return MESSAGE_TYPES;
    }

    @Override
    public Class<UnsubscribeMessageType> getMessageType() {
        return UnsubscribeMessageType.class;
    }

    @Override
    public void process(MessageWrapper<MqttUnsubscribeMessage> wrapper, MqttSession session, ContextView view) {
        MqttUnsubscribeMessage msg = wrapper.getMessage();
        ReceiveContext<?> context = view.get(ReceiveContext.class);
        TopicRegistry topicRegistry = context.getTopicRegistry();
        List<String> topics = msg.payload().topics();
        SharedSubscriptionRegistry sharedRegistry = context.getSharedSubscriptionRegistry();
        List<Integer> reasonCodes = removeSubscriptions(session, topicRegistry, sharedRegistry, topics);
        for (int i = 0; i < topics.size(); i++) {
            String filter = topics.get(i);
            boolean shared = SharedTopicFilter.status(filter) == SharedTopicFilter.Status.SHARED;
            if (shared ? shouldUnsubscribeCluster(filter, sharedRegistry)
                    : reasonCodes.get(i) == MqttReasonCodes.UnsubAck.SUCCESS.byteValue()) {
                clusterUnsubscribe(context, filter);
            }
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            session.write(MqttMessageBuilder.unsubAckMessage(
                    msg.variableHeader().messageId(), reasonCodes, MqttProperties.NO_PROPERTIES), false);
        } else {
            session.write(MqttMessageBuilder.unsubAckMessage(msg.variableHeader().messageId()), false);
        }
    }

    /**
     * 兼容旧测试的退订入口。
     *
     * <p>共享 filter 必须使用带 {@link SharedSubscriptionRegistry} 的重载，否则
     * 会误用一个临时注册表并吞掉真实退订。</p>
     *
     * @param session       会话
     * @param topicRegistry 主题注册中心
     * @param topics        filter 列表
     * @return 原因码列表
     */
    static List<Integer> removeSubscriptions(MqttSession session, TopicRegistry topicRegistry,
                                             List<String> topics) {
        for (String filter : topics) {
            if (SharedTopicFilter.status(filter) == SharedTopicFilter.Status.SHARED) {
                throw new IllegalArgumentException(
                        "shared unsubscribe requires shared registry: " + filter);
            }
        }
        return removeSubscriptions(session, topicRegistry,
                new DefaultSharedSubscriptionRegistry(), topics);
    }

    /**
     * 删除订阅并返回 per-filter 原因码。
     *
     * @param session        会话
     * @param topicRegistry  主题注册中心，可空
     * @param sharedRegistry 共享订阅注册表，可空
     * @param topics         filter 列表
     * @return 原因码列表，顺序与 topics 一致
     */
    static List<Integer> removeSubscriptions(MqttSession session, TopicRegistry topicRegistry,
                                             SharedSubscriptionRegistry sharedRegistry,
                                             List<String> topics) {
        List<Integer> reasonCodes = new ArrayList<>(topics.size());
        for (String filter : topics) {
            SharedTopicFilter.Status status = SharedTopicFilter.status(filter);
            if (status == SharedTopicFilter.Status.SHARED) {
                SharedTopicFilter.Parsed parsed = SharedTopicFilter.parse(filter);
                if (parsed != null && sharedRegistry != null) {
                    sharedRegistry.unregister(new SharedKey(
                            parsed.shareName(), parsed.baseFilter()), session);
                }
            } else if (status == SharedTopicFilter.Status.NOT_SHARED && topicRegistry != null) {
                topicRegistry.removeSubscribeTopic(new SubscribeTopic(
                        filter, MqttQoS.AT_MOST_ONCE, session));
            }
            boolean existed = session.removeSubscription(filter) != null;
            reasonCodes.add(existed
                    ? (int) MqttReasonCodes.UnsubAck.SUCCESS.byteValue()
                    : (int) MqttReasonCodes.UnsubAck.NO_SUBSCRIPTION_EXISTED.byteValue());
        }
        return reasonCodes;
    }

    /**
     * 判断退订后是否需要同步集群路由。
     *
     * @param filter        完整 filter
     * @param sharedRegistry 共享订阅注册表
     * @return 是否需要发送集群退订
     */
    static boolean shouldUnsubscribeCluster(String filter,
                                            SharedSubscriptionRegistry sharedRegistry) {
        SharedTopicFilter.Status status = SharedTopicFilter.status(filter);
        if (status == SharedTopicFilter.Status.INVALID) {
            return false;
        }
        if (status == SharedTopicFilter.Status.NOT_SHARED) {
            return true;
        }
        SharedTopicFilter.Parsed parsed = SharedTopicFilter.parse(filter);
        if (parsed == null || sharedRegistry == null) {
            return false;
        }
        return !sharedRegistry.hasMembers(new SharedKey(
                parsed.shareName(), parsed.baseFilter()));
    }

    private void clusterUnsubscribe(ReceiveContext<?> context, String topicFilter) {
        ClusterRegistry registry = context.getClusterRegistry();
        if (registry == null) return;
        MqttConfiguration.ClusterConfig config = context.getConfiguration().getClusterConfig();
        if (config == null || !config.isEnabled()) return;
        SubscribeTopicMessage stm = new SubscribeTopicMessage(config.getClusterId(), topicFilter, false);
        SchedulerTasks.subscribeOnCluster(contextHolder(),
                        registry.spreadPublishMessage(new ClusterMessage(stm, ClusterMessage.ClusterEvent.SUBSCRIBE)))
                .subscribe();
    }

}
