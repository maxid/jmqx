package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttMessage;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.Setter;
import lombok.ToString;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.context.ReceiveContext;

/**
 * MQTT 消息包装
 *
 * @author maxid
 * @since 2025/4/9 17:44
 */
@Getter
@Setter
@ToString
@RequiredArgsConstructor()
public class MessageWrapper<T extends MqttMessage> {

    /**
     * MQTT 消息
     */
    private final T                 message;
    /**
     * 消息时间
     */
    private final long              timestamp;
    /**
     * 是否集群消息
     */
    private final Boolean           clustered;
    /**
     * 定向投递目标设备 clientId（非空=定向投递，null=广播/主题路由）
     */
    private       String            clientId;
    /**
     * 共享发布目标组（PUBLISH_SHARED 使用）。
     * <p>非空=共享定向投递，与 clientId 互斥。
     */
    private       SharedGroup       sharedGroup;
    /**
     * MQTT 会话
     */
    private       MqttSession       session;
    /**
     * 消息入队时会话 generation 快照，用于处理阶段丢弃被接管连接的迟到消息。
     * generation 不一致的迟到消息会被丢弃，QoS0 可能丢失（Phase A 取舍）。
     */
    private       long              generation;
    /**
     * 入站报文的来源连接，用于接管/销毁时丢弃迟到消息
     */
    private       MqttConnection    connection;

}
