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
     * 原 PUBLISH 的 Packet Identifier；0 表示尚未分配。
     */
    private int packetId;

    /**
     * 是否为未确认消息的重传。
     */
    private boolean dup;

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
                .packetId(header.packetId())
                .dup(message.fixedHeader().isDup())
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
     * 消息已过期或当前无法分配 Packet Identifier 时返回 {@code null}，不得降低 QoS。
     *
     * @param session 会话
     * @return PUBLISH 消息；已过期或无法分配 Packet Identifier 返回 {@code null}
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
        int packetId = qos > 0 && this.packetId > 0 ? this.packetId
                : qos > 0 ? session.generateMessageId() : 0;
        MqttQoS deliveryQos = MqttQoS.valueOf(this.qos);
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], keep offline msg queued", session.getClientId());
            return null;
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            MqttProperties deliveryProperties = effective.toDeliveryProperties(now, null);
            return MqttMessageBuilder.publishMessage(dup, deliveryQos, retain, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body), deliveryProperties);
        }
        return MqttMessageBuilder.publishMessage(dup, deliveryQos, retain, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }

    /**
     * 判断该消息在指定时刻是否已经过期。
     *
     * @param nowMillis 当前时刻
     * @return true 表示已过期
     */
    public boolean isExpired(long nowMillis) {
        PublishProperties effective = properties != null
                ? properties
                : PublishProperties.ofLegacy(userProperties, subscriptionIdentifiers);
        return effective.expired(nowMillis);
    }

}
