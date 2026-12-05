package plus.jmqx.broker.mqtt.message;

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
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.HashMap;
import java.util.Optional;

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

    private String userProperties;

    /**
     * 根据 MQTT 发布消息构建保留消息
     *
     * @param message MQTT 发布消息
     * @return 保留消息
     */
    public static RetainMessage of(MqttPublishMessage message) {
        MqttPublishVariableHeader header = message.variableHeader();
        return RetainMessage.builder()
                .topic(header.topicName())
                .qos(message.fixedHeader().qosLevel().value())
                .retain(message.fixedHeader().isRetain())
                .body(MessageUtils.copyByteBuf(message.payload()))
                .userProperties(JacksonUtil.map2Json(Optional.ofNullable(header.properties())
                        .map(properties -> properties.getProperties(
                                MqttProperties.MqttPropertyType.USER_PROPERTY.value()))
                        .map(list -> {
                            HashMap<String, String> propertiesMap = new HashMap<>(list.size());
                            list.forEach(property -> {
                                MqttProperties.StringPair pair = (MqttProperties.StringPair) property.value();
                                propertiesMap.put(pair.key, pair.value);
                            });
                            return propertiesMap;
                        }).orElseGet(HashMap::new)))
                .build();
    }

    /**
     * 根据保留消息构建 PUBLISH（无附加属性）
     * <p>
     * 等价于调用三参数重载并传入 {@code extraProperties = null}。
     *
     * @param session  会话
     * @param topicQos 订阅授予 QoS
     * @return PUBLISH 消息；RETAIN 标志恒为 1
     */
    public MqttPublishMessage toPublishMessage(MqttSession session, int topicQos) {
        return toPublishMessage(session, topicQos, null);
    }

    /**
     * 根据保留消息构建 PUBLISH（支持附加属性）
     * <p>
     * 投递 QoS 取订阅授予 QoS 与保留消息 QoS 的较小值；报文 ID 耗尽时降级为 QoS0。
     * RETAIN 标志恒为 1（保留消息下发语义），v5 在存储的用户属性之后合并附加属性。
     *
     * @param session         会话
     * @param topicQos        订阅授予 QoS
     * @param extraProperties 附加属性（如 Subscription Identifier）；v3 忽略，可空
     * @return PUBLISH 消息；RETAIN 标志恒为 1
     */
    public MqttPublishMessage toPublishMessage(MqttSession session, int topicQos,
                                               MqttProperties extraProperties) {
        MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(topicQos, this.qos));
        int packetId = deliveryQos.value() > 0 ? session.generateMessageId() : 0;
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], degrade retain msg to QoS0", session.getClientId());
            packetId = 0;
            deliveryQos = MqttQoS.AT_MOST_ONCE;
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            MqttProperties properties = new MqttProperties();
            JacksonUtil.json2Map(userProperties, String.class, String.class)
                    .forEach((key, value) -> properties.add(new MqttProperties.UserProperty(key, value)));
            if (extraProperties != null) {
                extraProperties.listAll().forEach(properties::add);
            }
            return MqttMessageBuilder.publishMessage(false, deliveryQos, true, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body), properties);
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, true, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }

}
