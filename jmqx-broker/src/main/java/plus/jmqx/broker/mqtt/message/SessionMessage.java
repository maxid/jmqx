package plus.jmqx.broker.mqtt.message;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.Builder;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;

/**
 * MQTT 会话消息
 *
 * @author maxid
 * @since 2025/4/16 14:33
 */
@Data
@Builder
@Slf4j
public class SessionMessage {

    private int qos;

    private String topic;

    private byte[] body;

    private String clientId;

    private boolean retain;

    /**
     * 旧版用户属性 JSON
     * <p>
     * 有损（重复 key 会被覆盖），仅供旧构造路径/自定义持久化兼容；
     * 新路径以 {@link #properties} 为属性事实源。
     */
    private String userProperties;

    /**
     * 旧版订阅标识列表（MQTT 5）
     * <p>
     * 仅供旧构造路径/自定义持久化兼容；新路径以 {@link #properties} 为属性事实源。
     */
    private List<Integer> subscriptionIdentifiers;

    /**
     * 可持久化 PUBLISH 属性
     */
    @JsonIgnore
    private PublishProperties properties;

    /**
     * 根据客户端 ID 和 MQTT 发布消息构建会话消息（接收时刻取当前时间）
     *
     * @param clientId 客户端 ID
     * @param message  MQTT 发布消息
     * @return 会话消息
     */
    public static SessionMessage of(String clientId, MqttPublishMessage message) {
        return of(clientId, message, System.currentTimeMillis());
    }

    /**
     * 根据客户端 ID、MQTT 发布消息与接收时刻构建会话消息
     *
     * @param clientId         客户端 ID
     * @param message          MQTT 发布消息
     * @param receivedAtMillis 接收时刻（用于计算过期时间）
     * @return 会话消息
     */
    public static SessionMessage of(String clientId, MqttPublishMessage message, long receivedAtMillis) {
        return of(clientId, message, PublishProperties.fromPublish(message, receivedAtMillis));
    }

    /**
     * 使用已解析属性构建会话消息
     *
     * @param clientId   客户端 ID
     * @param message    发布消息
     * @param properties 属性（调用方负责过期时间语义）
     * @return 会话消息
     */
    @SuppressWarnings("deprecation")
    public static SessionMessage of(String clientId, MqttPublishMessage message,
                                    PublishProperties properties) {
        MqttPublishVariableHeader header = message.variableHeader();
        return SessionMessage.builder()
                .clientId(clientId)
                .topic(header.topicName())
                .qos(message.fixedHeader().qosLevel().value())
                .retain(message.fixedHeader().isRetain())
                .body(MessageUtils.copyByteBuf(message.payload()))
                .properties(properties)
                .userProperties(properties.userPropertiesAsJson())
                .subscriptionIdentifiers(properties.getSubscriptionIdentifiers())
                .build();
    }

    /**
     * 构建离线/待发 PUBLISH
     * <p>
     * 保留 RETAIN 标志；v5 写出全部可持久化属性与剩余过期时间，并自动包含
     * {@link PublishProperties} 中的 Subscription Identifier；v3 不写属性。
     * 消息已过期时返回 {@code null}，调用方必须跳过该消息。
     *
     * @param session 会话
     * @return PUBLISH 消息；已过期返回 {@code null}
     */
    public MqttPublishMessage toPublishMessage(MqttSession session) {
        long now = System.currentTimeMillis();
        PublishProperties effective = properties != null
                ? properties
                : PublishProperties.ofLegacy(userProperties, subscriptionIdentifiers);
        if (effective.expired(now)) {
            log.debug("offline message expired for [{}], topic={}", session.getClientId(), topic);
            return null;
        }
        int packetId = qos > 0 ? session.generateMessageId() : 0;
        MqttQoS deliveryQos = MqttQoS.valueOf(this.qos);
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], degrade offline msg to QoS0", session.getClientId());
            packetId = 0;
            deliveryQos = MqttQoS.AT_MOST_ONCE;
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            MqttProperties deliveryProperties = effective.toDeliveryProperties(now, null);
            return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body), deliveryProperties);
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }

}
