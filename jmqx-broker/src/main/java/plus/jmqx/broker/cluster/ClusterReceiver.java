package plus.jmqx.broker.cluster;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.cluster.impl.DefaultClusterRegistry;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.context.MqttReceiveContext;
import plus.jmqx.broker.mqtt.message.CloseMqttMessage;
import plus.jmqx.broker.mqtt.message.HeapMqttMessage;
import plus.jmqx.broker.mqtt.message.MessageDispatcher;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.SharedGroup;
import plus.jmqx.broker.mqtt.message.SubscribeTopicMessage;
import plus.jmqx.broker.mqtt.session.SessionManager;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;

import static plus.jmqx.broker.cluster.ClusterMessage.ClusterEvent.PUBLISH;
import static plus.jmqx.broker.cluster.ClusterMessage.ClusterEvent.PUBLISH_SHARED;
import static plus.jmqx.broker.cluster.ClusterMessage.ClusterEvent.PUBLISH_TARGET;
import static plus.jmqx.broker.cluster.ClusterMessage.ClusterEvent.SUBSCRIBE;

/**
 * 集群服务
 *
 * @author maxid
 * @since 2025/4/17 10:13
 */
@Slf4j
public class ClusterReceiver {

    private final MqttReceiveContext context;

    /**
     * 构造集群接收器
     *
     * @param context 接收上下文
     */
    public ClusterReceiver(MqttReceiveContext context) {
        this.context = context;
    }

    /**
     * 注册集群并监听集群消息
     */
    public void registry() {
        MqttConfiguration.ClusterConfig config = context.getConfiguration().getClusterConfig();
        ClusterRegistry cluster = context.getClusterRegistry();
        MessageDispatcher messageDispatcher = context.getMessageDispatcher();
        if (config.isEnabled()) {
            if (cluster instanceof DefaultClusterRegistry) {
                Flux.interval(Duration.ofSeconds(60))
                        .subscribe(index -> log.debug("Using fake cluster mode base on DefaultClusterRegistry."));
            } else {
                // 注册集群
                cluster.registry(config);
                // 监听集群消息
                cluster.handlerClusterMessage()
                        .doOnError(err -> log.error("cluster accept", err))
                        .onErrorResume(err -> Mono.empty())
                        .subscribe(message -> {
                            try {
                                ClusterMessage.ClusterEvent event = message.getClusterEvent();
                                if (PUBLISH.equals(event) || PUBLISH_TARGET.equals(event)
                                        || PUBLISH_SHARED.equals(event)) {
                                    HeapMqttMessage heapMqttMessage = (HeapMqttMessage) message.getMessage();
                                    messageDispatcher.dispatch(ClusterSession.wrapClientId(heapMqttMessage.getClientId()),
                                            getMqttMessage(heapMqttMessage, event),
                                            context);
                                } else if (SUBSCRIBE.equals(event)) {
                                    SubscribeTopicMessage stm = (SubscribeTopicMessage) message.getMessage();
                                    ClusterRegistry registry = context.getClusterRegistry();
                                    SharedTopicFilter.Status status =
                                            SharedTopicFilter.status(stm.getTopicFilter());
                                    if (status == SharedTopicFilter.Status.SHARED) {
                                        SharedTopicFilter.Parsed parsed =
                                                SharedTopicFilter.parse(stm.getTopicFilter());
                                        if (stm.isSubscribe()) {
                                            registry.subscribeSharedTopic(parsed.shareName(),
                                                    parsed.baseFilter(), stm.getNodeId());
                                        } else {
                                            registry.unsubscribeSharedTopic(parsed.shareName(),
                                                    parsed.baseFilter(), stm.getNodeId());
                                        }
                                    } else if (status == SharedTopicFilter.Status.INVALID) {
                                        log.warn("invalid shared subscription filter from cluster: {}",
                                                stm.getTopicFilter());
                                    } else if (stm.isSubscribe()) {
                                        registry.subscribeTopic(stm.getTopicFilter(), stm.getNodeId());
                                    } else {
                                        registry.unsubscribeTopic(stm.getTopicFilter(), stm.getNodeId());
                                    }
                                } else {
                                    CloseMqttMessage closeMqttMessage = (CloseMqttMessage) message.getMessage();
                                    Optional.ofNullable(context.getSessionRegistry().get(closeMqttMessage.getClientId()))
                                            .ifPresent(session -> {
                                                SessionManager manager = context.getSessionManager();
                                                if (manager != null) {
                                                    manager.destroy(session, SessionManager.DestroyReason.CLUSTER_CLOSE);
                                                } else {
                                                    session.close();
                                                }
                                            });
                                }
                            } catch (Exception e) {
                                log.error("cluster message process error", e);
                            } finally {
                                cluster.onMessageConsumed();
                            }
                        });
            }
        }
    }

    /**
     * 将集群消息转换为 MQTT 消息
     * <p>
     * 「改写剩余秒」与 wrapper timestamp 使用同一发送端接收时刻基准：
     * 过期时间只在此处按该基准折算一次，下游用 wrapper timestamp 还原时不会再提前扣减，
     * 最终 send 时再扣一次真实的传输延迟。
     *
     * @param message 集群消息
     * @param event   集群消息类型
     * @return MQTT 消息包装
     */
    static MessageWrapper<MqttMessage> getMqttMessage(HeapMqttMessage message, ClusterMessage.ClusterEvent event) {
        long receivedAt = message.getTimestamp() > 0 ? message.getTimestamp() : System.currentTimeMillis();
        if (message.getTimestamp() <= 0) {
            log.debug("cluster message timestamp missing, fallback to receive time: topic={}, clientId={}",
                    message.getTopic(), message.getClientId());
        }
        SharedGroup sharedGroup = PUBLISH_SHARED.equals(event)
                ? new SharedGroup(message.getShareName(), message.getShareFilter())
                : null;
        MqttProperties properties = message.getProperties() == null
                ? MqttProperties.NO_PROPERTIES
                : message.getProperties().toDeliveryProperties(receivedAt, null);
        MessageWrapper<MqttMessage> wrapper = new MessageWrapper<>(MqttMessageBuilder.publishMessage(false,
                MqttQoS.valueOf(message.getQos()),
                message.isRetain(),
                0,
                message.getTopic(),
                Unpooled.wrappedBuffer(
                        JacksonUtil.dynamicJson(message.getMessage()).getBytes(StandardCharsets.UTF_8)
                ),
                properties),
                receivedAt,
                Boolean.TRUE
        );
        // 设置向指定客户端设备发布消息
        if (PUBLISH_TARGET.equals(event)) {
            wrapper.setClientId(message.getClientId());
        } else if (sharedGroup != null) {
            wrapper.setSharedGroup(sharedGroup);
        }
        return wrapper;
    }

}
