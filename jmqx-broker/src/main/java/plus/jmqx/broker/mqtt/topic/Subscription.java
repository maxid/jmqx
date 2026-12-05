package plus.jmqx.broker.mqtt.topic;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import lombok.Getter;

import java.util.Objects;

/**
 * MQTT 5 会话订阅（filter 唯一，重订阅整体替换）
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
    private final Integer subscriptionIdentifier;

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
