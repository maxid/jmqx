package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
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
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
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
        List<Integer> reasonCodes = new ArrayList<>(topics.size());
        List<String> removed = new ArrayList<>();
        for (String filter : topics) {
            boolean existed = session.removeSubscription(filter) != null;
            topicRegistry.removeSubscribeTopic(new SubscribeTopic(
                    filter, MqttQoS.AT_MOST_ONCE, session));
            reasonCodes.add(existed ? 0x00 : 0x11);
            if (existed) {
                removed.add(filter);
            }
        }
        for (String filter : removed) {
            clusterUnsubscribe(context, filter);
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            session.write(MqttMessageBuilder.unsubAckMessage(
                    msg.variableHeader().messageId(), reasonCodes, MqttProperties.NO_PROPERTIES), false);
        } else {
            session.write(MqttMessageBuilder.unsubAckMessage(msg.variableHeader().messageId()), false);
        }
    }

    /**
     * 删除订阅并返回 per-filter 原因码
     *
     * @param session       会话
     * @param topicRegistry 主题注册中心，可空（测试）
     * @param topics        filter 列表
     * @return 原因码列表，顺序与 topics 一致
     */
    static List<Integer> removeSubscriptions(MqttSession session, TopicRegistry topicRegistry,
                                             List<String> topics) {
        List<Integer> reasonCodes = new ArrayList<>(topics.size());
        for (String filter : topics) {
            boolean existed = session.removeSubscription(filter) != null;
            if (topicRegistry != null) {
                topicRegistry.removeSubscribeTopic(new SubscribeTopic(
                        filter, MqttQoS.AT_MOST_ONCE, session));
            }
            reasonCodes.add(existed ? 0x00 : 0x11);
        }
        return reasonCodes;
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
