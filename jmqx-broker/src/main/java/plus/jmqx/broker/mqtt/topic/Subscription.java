package plus.jmqx.broker.mqtt.topic;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import lombok.Getter;

import java.util.Objects;

/**
 * MQTT 5 会话订阅（filter 唯一，重订阅整体替换）
 *
 * <p>相等性仅基于 {@link #topicFilter}：同一会话内一个 filter 至多对应一个订阅，
 * 重订阅时会整体替换旧对象，因此仅 QoS、选项或订阅标识不同的实例仍视为相等。
 * 该语义服务于会话订阅索引的查找与更新，不表示两个订阅的协议含义完全一致。
 *
 * @author maxid
 * @since 2026/12/5
 */
@Getter
public final class Subscription {

    private final String topicFilter;
    private final MqttQoS grantedQos;
    private final boolean noLocal;
    private final boolean retainAsPublished;
    private final MqttSubscriptionOption.RetainedHandlingPolicy retainHandling;
    private final Integer subscriptionIdentifier; // null = 未设置

    /**
     * 创建不可变订阅。
     *
     * <p>此处仅做空值校验（filter、QoS、retainHandling 非空），不做协议范围校验：
     * 订阅标识 1..268435455、filter 非空、QoS 合法等由 {@code SubscribeProcessor}
     * 在解析阶段校验。
     *
     * @param topicFilter            主题过滤器，不能为空
     * @param grantedQos             授予 QoS，不能为空
     * @param noLocal                是否不接收本客户端发布的消息
     * @param retainAsPublished      是否保留发布时的 retain 标志
     * @param retainHandling         保留消息发送策略，不能为空
     * @param subscriptionIdentifier 订阅标识；null 表示未设置
     */
    public Subscription(String topicFilter,
                        MqttQoS grantedQos,
                        boolean noLocal,
                        boolean retainAsPublished,
                        MqttSubscriptionOption.RetainedHandlingPolicy retainHandling,
                        Integer subscriptionIdentifier) {
        this.topicFilter = Objects.requireNonNull(topicFilter, "topicFilter");
        this.grantedQos = Objects.requireNonNull(grantedQos, "grantedQos");
        this.noLocal = noLocal;
        this.retainAsPublished = retainAsPublished;
        this.retainHandling = Objects.requireNonNull(retainHandling, "retainHandling");
        this.subscriptionIdentifier = subscriptionIdentifier;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Subscription that)) {
            return false;
        }
        return topicFilter.equals(that.topicFilter);
    }

    /**
     * 复制订阅并替换授予 QoS
     *
     * @param qos 新授予 QoS
     * @return 新订阅
     */
    public Subscription withGrantedQos(MqttQoS qos) {
        return new Subscription(topicFilter, qos, noLocal, retainAsPublished,
                retainHandling, subscriptionIdentifier);
    }

    @Override
    public int hashCode() {
        return topicFilter.hashCode();
    }

    @Override
    public String toString() {
        return "Subscription{topicFilter='" + topicFilter + "', qos=" + grantedQos
                + ", noLocal=" + noLocal + ", rap=" + retainAsPublished
                + ", rh=" + retainHandling + ", id=" + subscriptionIdentifier + '}';
    }
}
