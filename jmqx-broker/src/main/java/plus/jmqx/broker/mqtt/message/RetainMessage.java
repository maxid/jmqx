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
 * MQTT 保留消息
 *
 * @author maxid
 * @since 2025/4/16 14:22
 */
@Data
@Builder
@Slf4j
public class RetainMessage {

    private int qos;

    private String topic;

    private byte[] body;

    private boolean retain;

    /**
     * 旧版用户属性 JSON
     * <p>
     * 有损（重复 key 会被覆盖），仅供旧构造路径/自定义持久化兼容；
     * 新路径以 {@link #properties} 为属性事实源。
     */
    private String userProperties;

    /**
     * 可持久化 PUBLISH 属性
     */
    @JsonIgnore
    private PublishProperties properties;

    /**
     * 根据 MQTT 发布消息构建保留消息（接收时刻取当前时间）
     *
     * @param message MQTT 发布消息
     * @return 保留消息
     */
    public static RetainMessage of(MqttPublishMessage message) {
        return of(message, System.currentTimeMillis());
    }

    /**
     * 根据 MQTT 发布消息与接收时刻构建保留消息
     *
     * @param message          MQTT 发布消息
     * @param receivedAtMillis 接收时刻（用于计算过期时间）
     * @return 保留消息
     */
    public static RetainMessage of(MqttPublishMessage message, long receivedAtMillis) {
        return of(message, PublishProperties.fromPublish(message, receivedAtMillis));
    }

    /**
     * 使用已解析属性构建保留消息
     *
     * @param message    MQTT 发布消息
     * @param properties 属性（调用方负责过期时间语义）
     * @return 保留消息
     */
    @SuppressWarnings("deprecation")
    public static RetainMessage of(MqttPublishMessage message, PublishProperties properties) {
        MqttPublishVariableHeader header = message.variableHeader();
        // 保留消息是主题级数据，不携带发布者侧的 Subscription Identifier
        PublishProperties retained = properties.withSubscriptionIdentifiers(List.of());
        return RetainMessage.builder()
                .topic(header.topicName())
                .qos(message.fixedHeader().qosLevel().value())
                .retain(message.fixedHeader().isRetain())
                .body(MessageUtils.copyByteBuf(message.payload()))
                .properties(retained)
                .userProperties(retained.userPropertiesAsJson())
                .build();
    }

    /**
     * 根据保留消息构建 PUBLISH（无附加属性）
     * <p>
     * 等价于调用三参数重载并传入 {@code extraProperties = null}。
     *
     * @param session  会话
     * @param topicQos 订阅授予 QoS
     * @return PUBLISH 消息；RETAIN 标志恒为 1；已过期返回 {@code null}
     */
    public MqttPublishMessage toPublishMessage(MqttSession session, int topicQos) {
        return toPublishMessage(session, topicQos, null);
    }

    /**
     * 根据保留消息构建 PUBLISH（支持附加属性）
     * <p>
     * 投递 QoS 取订阅授予 QoS 与保留消息 QoS 的较小值；报文 ID 耗尽时不构造报文。
     * RETAIN 标志恒为 1（保留消息下发语义），v5 写出全部可持久化属性与剩余过期时间，
     * 最后合并附加属性。消息已过期时返回 {@code null}，调用方必须跳过该消息。
     *
     * @param session         会话
     * @param topicQos        订阅授予 QoS
     * @param extraProperties 附加属性（如 Subscription Identifier）；v3 忽略，可空
     * @return PUBLISH 消息；RETAIN 标志恒为 1；已过期返回 {@code null}
     */
    public MqttPublishMessage toPublishMessage(MqttSession session, int topicQos,
                                               MqttProperties extraProperties) {
        long now = System.currentTimeMillis();
        PublishProperties effective = properties != null
                ? properties
                : PublishProperties.ofLegacy(userProperties, null);
        if (effective.expired(now)) {
            log.debug("retained message expired for [{}], topic={}", session.getClientId(), topic);
            return null;
        }
        MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(topicQos, this.qos));
        int packetId = deliveryQos.value() > 0 ? session.generateMessageId() : 0;
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], skip retain delivery", session.getClientId());
            return null;
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            return MqttMessageBuilder.publishMessage(false, deliveryQos, true, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body),
                    effective.toDeliveryProperties(now, extraProperties));
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, true, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }

    /**
     * 判断该保留消息在指定时刻是否已经过期。
     *
     * @param nowMillis 当前时刻
     * @return true 表示已过期
     */
    public boolean isExpired(long nowMillis) {
        PublishProperties effective = properties != null
                ? properties
                : PublishProperties.ofLegacy(userProperties, null);
        return effective.expired(nowMillis);
    }

}
