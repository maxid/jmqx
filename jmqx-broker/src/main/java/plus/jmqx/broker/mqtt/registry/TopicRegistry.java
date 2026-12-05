package plus.jmqx.broker.mqtt.registry;

import io.netty.handler.codec.mqtt.MqttQoS;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.spi.DynamicLoader;

import java.util.Map;
import java.util.Set;

/**
 * Topic 注册中心
 *
 * @author maxid
 * @since 2025/4/9 11:58
 */
public interface TopicRegistry {

    /**
     * Topic 注册中心单例
     */
    TopicRegistry INSTANCE = DynamicLoader.findFirst(TopicRegistry.class).orElse(null);

    /**
     * 绑定主题跟会话关系
     * <p>
     * 调用方必须同时以相同 filter/session 调用 {@link MqttSession#putSubscription}，
     * 且先写会话索引、再写 registry，保证 registry 不是会话索引的超集。
     *
     * @param topicFilter 订阅主题
     * @param session     会话
     * @param qos         MQTT 质量服务等级
     */
    void registrySubscribeTopic(String topicFilter, MqttSession session, MqttQoS qos);

    /**
     * 绑定主题跟会话关系
     * <p>
     * 调用方必须同时以相同 filter/session 调用 {@link MqttSession#putSubscription}，
     * 且先写会话索引、再写 registry，保证 registry 不是会话索引的超集。
     *
     * @param subscribeTopic 订阅对象
     */
    void registrySubscribeTopic(SubscribeTopic subscribeTopic);

    /**
     * 清除订阅消息
     * <p>
     * 仅移除会话索引中存在的 filter，应在 {@link MqttSession#clearSubscriptions()} 之前调用，
     * 以保证 registry 与会话索引同步清理。
     *
     * @param mqttChannel 会话
     */
    void clear(MqttSession mqttChannel);

    /**
     * registryTopicConnection
     * 取消订阅关系
     * <p>
     * 与 {@link #registrySubscribeTopic(SubscribeTopic)} 配对使用：调用方应先移除 registry 条目，
     * 再以相同 filter 移除会话索引，保证 registry 不是会话索引的超集。
     *
     * @param subscribeTopic 订阅对象
     */
    void removeSubscribeTopic(SubscribeTopic subscribeTopic);

    /**
     * 获取topic的会话
     *
     * @param topicName 主题名称
     * @param qos       MQTT 质量服务等级
     * @return 订阅集合
     */
    Set<SubscribeTopic> getSubscribesByTopic(String topicName, MqttQoS qos);

    /**
     * 绑定订阅关系
     * <p>
     * 每个订阅都必须先写入对应会话索引（{@link MqttSession#putSubscription}）再注册 registry，
     * 保持 filter/session 一致，避免 registry 成为会话索引的超集。
     *
     * @param subscribeTopics 订阅集合
     */
    void registrySubscribesTopic(Set<SubscribeTopic> subscribeTopics);

    /**
     * 获取所有topic信息
     *
     * @return 主题与会话映射
     */
    Map<String, Set<MqttSession>> getAllTopics();

    /**
     * 获取总数
     *
     * @return 订阅总数
     */
    Integer counts();

}
