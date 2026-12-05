package plus.jmqx.broker.mqtt.message.interceptor;

import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import plus.jmqx.broker.config.Configuration;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.HeapMqttMessage;
import plus.jmqx.broker.mqtt.message.MessageDispatcher;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.PublishProperties;
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import plus.jmqx.broker.spi.DynamicLoader;
import reactor.netty.ReactorNetty;

import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 消息代理
 *
 * @author maxid
 * @since 2025/4/16 17:27
 */
public class MessageProxy {

    private final List<Interceptor> interceptors = DynamicLoader.findAll(Interceptor.class)
            .sorted(Comparator.comparing(Interceptor::sort))
            .collect(Collectors.toList());

    /**
     * 对消息分发器进行代理包装，形成拦截器链
     *
     * @param adapter 消息分发器
     * @return 代理后的消息分发器
     */
    public MessageDispatcher proxy(MessageDispatcher adapter) {
        adapter = new TailIntercept().proxy(adapter);
        for (Interceptor interceptor : interceptors) {
            adapter = interceptor.proxy(adapter);
        }
        return new HeadIntercept().proxy(adapter);
    }

    static class TailIntercept implements Interceptor {

        @Override
        @SuppressWarnings("unchecked")
        public Object intercept(Invocation invocation) {
            MqttSession session = (MqttSession) invocation.getArgs()[0];
            MessageWrapper<MqttMessage> wrapper = (MessageWrapper<MqttMessage>) invocation.getArgs()[1];
            ReceiveContext<Configuration> context = (ReceiveContext<Configuration>) invocation.getArgs()[2];
            MqttMessage message = wrapper.getMessage();
            if (!wrapper.getClustered() && message instanceof MqttPublishMessage publishMessage) {
                if (context.getConfiguration().getClusterConfig().isEnabled()) {
                    HeapMqttMessage heapMqttMessage = this.clusterMessage(publishMessage, session, wrapper.getTimestamp());
                    // 定向投递使用 PUBLISH_TARGET 事件，复用 HeapMqttMessage.clientId 作为目标 ID
                    ClusterMessage.ClusterEvent event = ClusterMessage.ClusterEvent.PUBLISH;
                    if (wrapper.getClientId() != null) {
                        event = ClusterMessage.ClusterEvent.PUBLISH_TARGET;
                        heapMqttMessage.setClientId(wrapper.getClientId());
                    }
                    SchedulerTasks.subscribeOnCluster(
                                    NamespaceContextHolder.get(
                                            context.getConfiguration().getClusterConfig().getNamespace(),
                                            context.getConfiguration().getClusterConfig().getNode()),
                                    context.getClusterRegistry().spreadPublishMessage(new ClusterMessage(heapMqttMessage, event)))
                            .subscribe();
                }
            }
            return invocation.proceed();
        }

        @Override
        public int sort() {
            return 0;
        }

        private HeapMqttMessage clusterMessage(MqttPublishMessage message, MqttSession session, long timestamp) {
            MqttPublishVariableHeader header = message.variableHeader();
            MqttFixedHeader fixedHeader = message.fixedHeader();
            return HeapMqttMessage.builder()
                    .timestamp(timestamp)
                    .clientId(session.getClientId())
                    .message(JacksonUtil.dynamic(new String(MessageUtils.copyReleaseByteBuf(message.payload()), StandardCharsets.UTF_8)))
                    .topic(header.topicName())
                    .retain(fixedHeader.isRetain())
                    .qos(fixedHeader.qosLevel().value())
                    .properties(PublishProperties.fromPublish(message,
                                    timestamp > 0 ? timestamp : System.currentTimeMillis())
                            .withSubscriptionIdentifiers(List.of()))
                    .build();
        }
    }

    static class HeadIntercept implements Interceptor {

        @Override
        @SuppressWarnings("unchecked")
        public Object intercept(Invocation invocation) {
            MessageWrapper<MqttMessage> wrapper = (MessageWrapper<MqttMessage>) invocation.getArgs()[1];
            MqttMessage message = wrapper.getMessage();
            try {
                if (message instanceof MqttPublishMessage publishMessage) {
                    publishMessage.retain();
                }
                return invocation.proceed();
            } finally {
                if (wrapper.getClustered()) {
                    ReactorNetty.safeRelease(message.payload());
                }
            }
        }

        @Override
        public int sort() {
            return 0;
        }
    }

}
