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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;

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

    private String userProperties;

    /**
     * 订阅标识列表（MQTT 5）；无标识时为 null 或空列表
     */
    private List<Integer> subscriptionIdentifiers;

    /**
     * 根据客户端 ID 和 MQTT 发布消息构建会话消息
     * <p>
     * 保留 RETAIN 标志、用户属性与全部 Subscription Identifier；属性缺省时不抛 NPE。
     *
     * @param clientId 客户端 ID
     * @param message  MQTT 发布消息
     * @return 会话消息
     */
    public static SessionMessage of(String clientId, MqttPublishMessage message) {
        MqttPublishVariableHeader header = message.variableHeader();
        MqttProperties properties = header.properties();
        List<Integer> subscriptionIdentifiers = new ArrayList<>();
        if (properties != null) {
            for (MqttProperties.MqttProperty<?> property : properties.getProperties(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())) {
                subscriptionIdentifiers.add(((MqttProperties.IntegerProperty) property).value());
            }
        }
        return SessionMessage.builder()
                .clientId(clientId)
                .topic(header.topicName())
                .qos(message.fixedHeader().qosLevel().value())
                .retain(message.fixedHeader().isRetain())
                .body(MessageUtils.copyByteBuf(message.payload()))
                .userProperties(JacksonUtil.map2Json(Optional.ofNullable(properties)
                                .map(props -> props.getProperties(
                                        MqttProperties.MqttPropertyType.USER_PROPERTY.value()))
                        .map(list -> {
                            HashMap<String, String> propertiesMap = new HashMap<>(list.size());
                            list.forEach(property -> {
                                MqttProperties.StringPair pair = (MqttProperties.StringPair) property.value();
                                propertiesMap.put(pair.key, pair.value);
                            });
                            return propertiesMap;
                        }).orElseGet(HashMap::new)))
                .subscriptionIdentifiers(subscriptionIdentifiers)
                .build();
    }

    /**
     * 构建离线/待发 PUBLISH
     * <p>
     * 保留 RETAIN 标志；v5 写入存储的用户属性与 Subscription Identifier，v3 不写属性。
     *
     * @param session 会话
     * @return PUBLISH 消息
     */
    public MqttPublishMessage toPublishMessage(MqttSession session) {
        int packetId = qos > 0 ? session.generateMessageId() : 0;
        MqttQoS deliveryQos = MqttQoS.valueOf(this.qos);
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], degrade offline msg to QoS0", session.getClientId());
            packetId = 0;
            deliveryQos = MqttQoS.AT_MOST_ONCE;
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            MqttProperties properties = new MqttProperties();
            JacksonUtil.json2Map(userProperties, String.class, String.class)
                    .forEach((key, value) -> properties.add(new MqttProperties.UserProperty(key, value)));
            if (subscriptionIdentifiers != null) {
                for (Integer identifier : subscriptionIdentifiers) {
                    properties.add(new MqttProperties.IntegerProperty(
                            MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), identifier));
                }
            }
            return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body), properties);
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }

}
