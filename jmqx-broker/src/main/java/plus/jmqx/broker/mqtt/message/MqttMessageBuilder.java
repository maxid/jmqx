package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnAckVariableHeader;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectPayload;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageIdAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubAckPayload;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttSubscribePayload;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttUnsubAckMessage;
import io.netty.handler.codec.mqtt.MqttUnsubAckPayload;
import io.netty.handler.codec.mqtt.MqttUnsubscribeMessage;
import io.netty.handler.codec.mqtt.MqttUnsubscribePayload;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;

import java.util.List;
import java.util.Map;

import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE_5;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION;

/**
 * MQTT 消息构建器
 *
 * @author maxid
 * @since 2025/4/15 16:10
 */
public class MqttMessageBuilder {

    private static MqttProperties genMqttProperties(Map<String, String> userPropertiesMap) {
        MqttProperties mqttProperties = null;
        if (userPropertiesMap != null) {
            mqttProperties = new MqttProperties();
            MqttProperties.UserProperties userProperties = new MqttProperties.UserProperties();
            for (Map.Entry<String, String> entry : userPropertiesMap.entrySet()) {
                userProperties.add(entry.getKey(), entry.getValue());
            }
            mqttProperties.add(userProperties);
        }
        return mqttProperties;
    }

    /**
     * 创建 PUBLISH 消息（带 MqttProperties）
     *
     * @param isDup      是否重复分发
     * @param qoS        MQTT 服务质量等级
     * @param isRetain   是否保留消息
     * @param messageId  消息 ID
     * @param topic      主题
     * @param message    消息体
     * @param properties MQTT 属性
     * @return PUBLISH 消息
     */
    public static MqttPublishMessage publishMessage(boolean isDup, MqttQoS qoS, boolean isRetain, int messageId, String topic, ByteBuf message, MqttProperties properties) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.PUBLISH, isDup, qoS, isRetain, 0);
        MqttPublishVariableHeader mqttPublishVariableHeader = new MqttPublishVariableHeader(topic, messageId, properties);
        MqttPublishMessage mqttPublishMessage = new MqttPublishMessage(mqttFixedHeader, mqttPublishVariableHeader, message);
        return mqttPublishMessage;
    }

    /**
     * 创建 PUBLISH 消息（带用户属性，不保留）
     *
     * @param isDup             是否重复分发
     * @param qoS               MQTT 服务质量等级
     * @param messageId         消息 ID
     * @param topic             主题
     * @param message           消息体
     * @param userPropertiesMap 用户属性映射
     * @return PUBLISH 消息
     */
    public static MqttPublishMessage publishMessage(boolean isDup, MqttQoS qoS, int messageId, String topic, ByteBuf message, Map<String, String> userPropertiesMap) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.PUBLISH, isDup, qoS, false, 0);
        MqttPublishVariableHeader mqttPublishVariableHeader = new MqttPublishVariableHeader(topic, messageId, genMqttProperties(userPropertiesMap));
        MqttPublishMessage mqttPublishMessage = new MqttPublishMessage(mqttFixedHeader, mqttPublishVariableHeader, message);
        return mqttPublishMessage;
    }

    /**
     * 创建 PUBLISH 消息（带用户属性和保留标志）
     *
     * @param isDup             是否重复分发
     * @param qoS               MQTT 服务质量等级
     * @param isRetain          是否保留消息
     * @param messageId         消息 ID
     * @param topic             主题
     * @param message           消息体
     * @param userPropertiesMap 用户属性映射
     * @return PUBLISH 消息
     */
    public static MqttPublishMessage publishMessage(boolean isDup, MqttQoS qoS, boolean isRetain, int messageId, String topic, ByteBuf message, Map<String, String> userPropertiesMap) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.PUBLISH, isDup, qoS, isRetain, 0);
        MqttPublishVariableHeader mqttPublishVariableHeader = new MqttPublishVariableHeader(topic, messageId, genMqttProperties(userPropertiesMap));
        MqttPublishMessage mqttPublishMessage = new MqttPublishMessage(mqttFixedHeader, mqttPublishVariableHeader, message);
        return mqttPublishMessage;
    }

    /**
     * 创建 PUBLISH 消息（无保留、无属性）
     *
     * @param isDup     是否重复分发
     * @param qoS       MQTT 服务质量等级
     * @param messageId 消息 ID
     * @param topic     主题
     * @param message   消息体
     * @return PUBLISH 消息
     */
    public static MqttPublishMessage publishMessage(boolean isDup, MqttQoS qoS, int messageId, String topic, ByteBuf message) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.PUBLISH, isDup, qoS, false, 0);
        MqttPublishVariableHeader mqttPublishVariableHeader = new MqttPublishVariableHeader(topic, messageId);
        MqttPublishMessage mqttPublishMessage = new MqttPublishMessage(mqttFixedHeader, mqttPublishVariableHeader, message);
        return mqttPublishMessage;
    }

    /**
     * 创建 PUBLISH 消息（带保留标志，无属性）
     *
     * @param isDup     是否重复分发
     * @param qoS       MQTT 服务质量等级
     * @param isRetain  是否保留消息
     * @param messageId 消息 ID
     * @param topic     主题
     * @param message   消息体
     * @return PUBLISH 消息
     */
    public static MqttPublishMessage publishMessage(boolean isDup, MqttQoS qoS, boolean isRetain, int messageId, String topic, ByteBuf message) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.PUBLISH, isDup, qoS, isRetain, 0);
        MqttPublishVariableHeader mqttPublishVariableHeader = new MqttPublishVariableHeader(topic, messageId);
        MqttPublishMessage mqttPublishMessage = new MqttPublishMessage(mqttFixedHeader, mqttPublishVariableHeader, message);
        return mqttPublishMessage;
    }

    /**
     * 创建 PUBACK 消息
     *
     * @param messageId 消息 ID
     * @return PUBACK 消息
     */
    public static MqttPubAckMessage publishAckMessage(int messageId) {
        return ackMessage(MqttMessageType.PUBACK, messageId, false);
    }

    /**
     * 创建 PUBACK 消息（带原因码）
     *
     * @param messageId  消息 ID
     * @param reasonCode 原因码
     * @return PUBACK 消息
     */
    public static MqttPubAckMessage publishAckMessage(int messageId, byte reasonCode) {
        return ackMessage(MqttMessageType.PUBACK, messageId, false, reasonCode);
    }

    /**
     * 创建 PUBREC 消息
     *
     * @param messageId 消息 ID
     * @return PUBREC 消息
     */
    public static MqttPubAckMessage publishRecMessage(int messageId) {
        return ackMessage(MqttMessageType.PUBREC, messageId, false);
    }

    /**
     * 创建 PUBREC 消息（带原因码）
     *
     * @param messageId  消息 ID
     * @param reasonCode 原因码
     * @return PUBREC 消息
     */
    public static MqttPubAckMessage publishRecMessage(int messageId, byte reasonCode) {
        return ackMessage(MqttMessageType.PUBREC, messageId, false, reasonCode);
    }

    /**
     * PUBREL 消息
     *
     * @param messageId 消息ID
     * @return PUBREL 消息
     */
    public static MqttPubAckMessage publishRelMessage(int messageId) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 0x02);
        MqttMessageIdVariableHeader from = MqttMessageIdVariableHeader.from(messageId);
        return new MqttPubAckMessage(mqttFixedHeader, from);
    }

    /**
     * 创建 PUBCOMP 消息
     *
     * @param messageId 消息 ID
     * @return PUBCOMP 消息
     */
    public static MqttPubAckMessage publishCompMessage(int messageId) {
        return ackMessage(MqttMessageType.PUBCOMP, messageId, false);

    }

    /**
     * 创建 PUBACK 消息（带原因码与属性）
     *
     * @param messageId  消息 ID
     * @param reasonCode 原因码
     * @param properties MQTT 属性
     * @return PUBACK 消息
     */
    public static MqttPubAckMessage publishAckMessage(int messageId, byte reasonCode,
                                                      MqttProperties properties) {
        return ackMessage(MqttMessageType.PUBACK, messageId, false, reasonCode, properties);
    }

    /**
     * 创建 PUBREC 消息（带原因码与属性）
     *
     * @param messageId  消息 ID
     * @param reasonCode 原因码
     * @param properties MQTT 属性
     * @return PUBREC 消息
     */
    public static MqttPubAckMessage publishRecMessage(int messageId, byte reasonCode,
                                                      MqttProperties properties) {
        return ackMessage(MqttMessageType.PUBREC, messageId, false, reasonCode, properties);
    }

    /**
     * 创建 PUBREL 消息（带原因码与属性）
     *
     * @param messageId  消息 ID
     * @param reasonCode 原因码
     * @param properties MQTT 属性
     * @return PUBREL 消息
     */
    public static MqttPubAckMessage publishRelMessage(int messageId, byte reasonCode,
                                                      MqttProperties properties) {
        // 不能复用 ackMessage：PUBREL 需要 QoS1 + 0x02 的 fixed header
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.PUBREL, false,
                MqttQoS.AT_LEAST_ONCE, false, 0x02);
        return new MqttPubAckMessage(fixed, new MqttPubReplyMessageVariableHeader(
                messageId, reasonCode, properties == null ? MqttProperties.NO_PROPERTIES : properties));
    }

    /**
     * 创建 PUBCOMP 消息（带原因码与属性）
     *
     * @param messageId  消息 ID
     * @param reasonCode 原因码
     * @param properties MQTT 属性
     * @return PUBCOMP 消息
     */
    public static MqttPubAckMessage publishCompMessage(int messageId, byte reasonCode,
                                                       MqttProperties properties) {
        return ackMessage(MqttMessageType.PUBCOMP, messageId, false, reasonCode, properties);
    }

    private static MqttPubAckMessage ackMessage(MqttMessageType mqttMessageType, int messageId,
                                                boolean isRetain, byte reasonCode,
                                                MqttProperties properties) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(mqttMessageType, false,
                MqttQoS.AT_MOST_ONCE, isRetain, 0x02);
        MqttPubReplyMessageVariableHeader from = new MqttPubReplyMessageVariableHeader(
                messageId, reasonCode,
                properties == null ? MqttProperties.NO_PROPERTIES : properties);
        return new MqttPubAckMessage(mqttFixedHeader, from);
    }

    private static MqttPubAckMessage ackMessage(MqttMessageType mqttMessageType, int messageId, boolean isRetain) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(mqttMessageType, false, MqttQoS.AT_MOST_ONCE, isRetain, 0x02);
        MqttMessageIdVariableHeader from = MqttMessageIdVariableHeader.from(messageId);
        return new MqttPubAckMessage(mqttFixedHeader, from);
    }

    private static MqttPubAckMessage ackMessage(MqttMessageType mqttMessageType, int messageId, boolean isRetain, byte reasonCode) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(mqttMessageType, false, MqttQoS.AT_MOST_ONCE, isRetain, 0x02);
        MqttPubReplyMessageVariableHeader from = new MqttPubReplyMessageVariableHeader(messageId, reasonCode, MqttProperties.NO_PROPERTIES);
        return new MqttPubAckMessage(mqttFixedHeader, from);
    }

    /**
     * 创建 SUBACK 消息
     *
     * @param messageId 消息 ID
     * @param qos       服务质量等级列表
     * @return SUBACK 消息
     */
    public static MqttSubAckMessage subAckMessage(int messageId, List<Integer> qos) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.SUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0);
        MqttMessageIdVariableHeader variableHeader = MqttMessageIdVariableHeader.from(messageId);
        MqttSubAckPayload payload = new MqttSubAckPayload(qos);
        return new MqttSubAckMessage(mqttFixedHeader, variableHeader, payload);
    }

    /**
     * 创建 SUBACK 消息（带属性）
     *
     * @param messageId  消息 ID
     * @param qos        服务质量等级列表
     * @param properties MQTT 属性
     * @return SUBACK 消息
     */
    public static MqttSubAckMessage subAckMessage(int messageId, List<Integer> qos,
                                                  MqttProperties properties) {
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.SUBACK, false,
                MqttQoS.AT_MOST_ONCE, false, 0);
        MqttMessageIdAndPropertiesVariableHeader header = new MqttMessageIdAndPropertiesVariableHeader(
                messageId, properties == null ? MqttProperties.NO_PROPERTIES : properties);
        return new MqttSubAckMessage(fixed, header, new MqttSubAckPayload(qos));
    }

    /**
     * 创建 UNSUBACK 消息
     *
     * @param messageId 消息 ID
     * @return UNSUBACK 消息
     */
    public static MqttUnsubAckMessage unsubAckMessage(int messageId) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.UNSUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0x02);
        MqttMessageIdVariableHeader variableHeader = MqttMessageIdVariableHeader.from(messageId);
        return new MqttUnsubAckMessage(mqttFixedHeader, variableHeader);
    }

    /**
     * 创建 UNSUBACK 消息（带属性与逐过滤器原因码）
     * <p>
     * 仅用于 MQTT 5；v3.1.1 使用 {@link #unsubAckMessage(int)}。{@code reasonCodes}
     * 数量须与 topic filter 数一致，合法码为 0x00/0x11/0x80/0x83/0x87/0x8F/0x91。
     *
     * @param messageId   消息 ID
     * @param reasonCodes 逐过滤器原因码列表
     * @param properties  MQTT 属性
     * @return UNSUBACK 消息
     */
    public static MqttUnsubAckMessage unsubAckMessage(int messageId, List<Integer> reasonCodes,
                                                      MqttProperties properties) {
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.UNSUBACK, false,
                MqttQoS.AT_MOST_ONCE, false, 0x02);
        MqttMessageIdAndPropertiesVariableHeader header = new MqttMessageIdAndPropertiesVariableHeader(
                messageId, properties == null ? MqttProperties.NO_PROPERTIES : properties);
        List<Short> codes = new java.util.ArrayList<>(reasonCodes.size());
        for (Integer code : reasonCodes) {
            codes.add(code.shortValue());
        }
        return new MqttUnsubAckMessage(fixed, header, new MqttUnsubAckPayload(codes));
    }

    /**
     * 创建 CONNACK 消息
     *
     * @param connectReturnCode 连接返回码
     * @param version           MQTT 协议版本
     * @return CONNACK 消息
     */
    public static MqttConnAckMessage connectAckMessage(MqttConnectReturnCode connectReturnCode, byte version) {
        return connectAckMessage(connectReturnCode, version, false, null);
    }

    /**
     * 创建 CONNACK 消息（带 sessionPresent 与附加属性，使用默认能力）
     *
     * @param connectReturnCode 连接返回码
     * @param version           MQTT 协议版本
     * @param sessionPresent    是否复用了已有会话
     * @param extraProperties   附加属性（v5）；v3 忽略
     * @return CONNACK 消息
     */
    public static MqttConnAckMessage connectAckMessage(MqttConnectReturnCode connectReturnCode, byte version,
                                                       boolean sessionPresent,
                                                       MqttProperties extraProperties) {
        return connectAckMessage(connectReturnCode, version, sessionPresent, extraProperties,
                ServerCapabilities.defaults());
    }

    /**
     * 创建 CONNACK 消息（带能力集）
     * <p>
     * {@code capabilities == null} 表示不宣告任何服务端能力，此时 v5 CONNACK 仅写入
     * {@code extraProperties}；拒绝路径应传入 {@code null}。{@code extraProperties}
     * 在能力属性之后合并，同一属性 id 以 {@code extraProperties} 为准。
     *
     * @param connectReturnCode 连接返回码
     * @param version           MQTT 协议版本
     * @param sessionPresent    是否复用了已有会话
     * @param extraProperties   附加属性（v5）；v3 忽略
     * @param capabilities      服务端能力（可空）
     * @return CONNACK 消息
     */
    public static MqttConnAckMessage connectAckMessage(MqttConnectReturnCode connectReturnCode, byte version,
                                                       boolean sessionPresent,
                                                       MqttProperties extraProperties,
                                                       ServerCapabilities capabilities) {
        MqttProperties properties = MqttProperties.NO_PROPERTIES;
        if (MqttVersion.MQTT_5.protocolLevel() == version) {
            properties = capabilities == null ? new MqttProperties() : capabilities.toConnackProperties();
            if (extraProperties != null) {
                for (MqttProperties.MqttProperty<?> property : extraProperties.listAll()) {
                    properties.add(property);
                }
            }
            // mqtt3.0 error code transform
            connectReturnCode = v5ConnectReturnCode(connectReturnCode);
        }
        MqttConnAckVariableHeader mqttConnAckVariableHeader =
                new MqttConnAckVariableHeader(connectReturnCode, sessionPresent, properties);
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(
                MqttMessageType.CONNACK, false, MqttQoS.AT_MOST_ONCE, false, 0X02);
        return new MqttConnAckMessage(mqttFixedHeader, mqttConnAckVariableHeader);
    }

    /**
     * 将 v3 语义的 CONNACK 拒绝返回码映射为 v5 返回码
     * <p>
     * Netty 的 v3 拒绝枚举 byte 值为 0x01–0x05，而 MQTT 5 的失败原因码从 0x80 起；
     * v5 报文在构造诊断属性前必须先完成映射，否则低值码会被误判为成功码。
     * 不在映射表中的返回值（含已是 v5 的码）原样返回。
     *
     * @param connectReturnCode 连接返回码
     * @return v5 语义连接返回码
     */
    public static MqttConnectReturnCode v5ConnectReturnCode(MqttConnectReturnCode connectReturnCode) {
        switch (connectReturnCode) {
            case CONNECTION_REFUSED_IDENTIFIER_REJECTED:
                return MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID;
            case CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION:
                return MqttConnectReturnCode.CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION;
            case CONNECTION_REFUSED_SERVER_UNAVAILABLE:
                return MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE_5;
            case CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD:
                return MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD;
            case CONNECTION_REFUSED_NOT_AUTHORIZED:
                return MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5;
            default:
                return connectReturnCode;
        }
    }

    /**
     * 创建 SUBSCRIBE 消息
     *
     * @param messageId          消息 ID
     * @param topicSubscriptions 主题订阅列表
     * @return SUBSCRIBE 消息
     */
    public static MqttSubscribeMessage subMessage(int messageId, List<MqttTopicSubscription> topicSubscriptions) {
        MqttSubscribePayload mqttSubscribePayload = new MqttSubscribePayload(topicSubscriptions);
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.SUBSCRIBE, false, MqttQoS.AT_LEAST_ONCE, false, 0);
        MqttMessageIdVariableHeader mqttMessageIdVariableHeader = MqttMessageIdVariableHeader.from(messageId);
        return new MqttSubscribeMessage(mqttFixedHeader, mqttMessageIdVariableHeader, mqttSubscribePayload);
    }

    /**
     * 创建 UNSUBSCRIBE 消息
     *
     * @param messageId 消息 ID
     * @param topics    取消订阅的主题列表
     * @return UNSUBSCRIBE 消息
     */
    public static MqttUnsubscribeMessage unSubMessage(int messageId, List<String> topics) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.UNSUBSCRIBE, false, MqttQoS.AT_LEAST_ONCE, false, 0x02);
        MqttMessageIdVariableHeader variableHeader = MqttMessageIdVariableHeader.from(messageId);
        MqttUnsubscribePayload MqttUnsubscribeMessage = new MqttUnsubscribePayload(topics);
        return new MqttUnsubscribeMessage(mqttFixedHeader, variableHeader, MqttUnsubscribeMessage);
    }

    /**
     * 创建 CONNECT 消息
     *
     * @param clientId    客户端 ID
     * @param willTopic   遗嘱主题
     * @param willMessage 遗嘱消息
     * @param username    用户名
     * @param password    密码
     * @param isUsername  是否包含用户名
     * @param isPassword  是否包含密码
     * @param isWill      是否包含遗嘱
     * @param willQos     遗嘱消息 QoS
     * @param heart       心跳间隔（秒）
     * @return CONNECT 消息
     */
    public static MqttConnectMessage connectMessage(String clientId, String willTopic, String willMessage, String username, String password, boolean isUsername, boolean isPassword, boolean isWill, int willQos, int heart) {
        MqttConnectVariableHeader mqttConnectVariableHeader = new MqttConnectVariableHeader(MqttVersion.MQTT_3_1_1.protocolName(), MqttVersion.MQTT_3_1_1.protocolLevel(), isUsername, isPassword, false, willQos, isWill, false, heart);
        MqttConnectPayload mqttConnectPayload = new MqttConnectPayload(clientId, willTopic, isWill ? willMessage.getBytes() : null, username, isPassword ? password.getBytes() : null);
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(MqttMessageType.CONNECT, false, MqttQoS.AT_MOST_ONCE, false, 10);
        return new MqttConnectMessage(mqttFixedHeader, mqttConnectVariableHeader, mqttConnectPayload);
    }

    /**
     * 创建 MQTT 5.0 DISCONNECT 消息（带 Reason Code）
     *
     * @param reasonCode MQTT 5 Reason Code（如 0x8E Session taken over）
     * @return DISCONNECT 消息
     */
    public static MqttMessage disconnectMessage(byte reasonCode) {
        return disconnectMessage(reasonCode, MqttProperties.NO_PROPERTIES);
    }

    /**
     * 创建 MQTT 5.0 DISCONNECT 消息（带 Reason Code 与属性）
     *
     * @param reasonCode MQTT 5 Reason Code
     * @param properties MQTT 属性
     * @return DISCONNECT 消息
     */
    public static MqttMessage disconnectMessage(byte reasonCode, MqttProperties properties) {
        return MqttMessageBuilders.disconnect()
                .reasonCode(reasonCode)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
    }

    /**
     * 创建 MQTT 5 AUTH 报文。
     *
     * @param reasonCode 原因码
     * @param properties 属性
     * @return AUTH 消息
     */
    public static MqttMessage authMessage(byte reasonCode, MqttProperties properties) {
        return MqttMessageBuilders.auth()
                .reasonCode(reasonCode)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
    }

    /**
     * 去除控制包中的可选诊断属性，保留认证、能力协商及原因码等协议字段。
     *
     * @param message 原始控制报文
     * @return 去除 Reason String 和 User Property 后的报文；其他报文类型原样返回
     */
    public static MqttMessage withoutDiagnosticProperties(MqttMessage message) {
        if (message.variableHeader() instanceof MqttPubReplyMessageVariableHeader header) {
            return new MqttPubAckMessage(message.fixedHeader(), new MqttPubReplyMessageVariableHeader(
                    header.messageId(), header.reasonCode(), withoutDiagnostics(header.properties())));
        }
        if (message instanceof MqttConnAckMessage connAck) {
            MqttConnAckVariableHeader header = connAck.variableHeader();
            return new MqttConnAckMessage(connAck.fixedHeader(), new MqttConnAckVariableHeader(
                    header.connectReturnCode(), header.isSessionPresent(), withoutDiagnostics(header.properties())));
        }
        if (message instanceof MqttSubAckMessage subAck
                && subAck.variableHeader() instanceof MqttMessageIdAndPropertiesVariableHeader header) {
            return new MqttSubAckMessage(subAck.fixedHeader(), new MqttMessageIdAndPropertiesVariableHeader(
                    header.messageId(), withoutDiagnostics(header.properties())), subAck.payload());
        }
        if (message instanceof MqttUnsubAckMessage unsubAck
                && unsubAck.variableHeader() instanceof MqttMessageIdAndPropertiesVariableHeader header) {
            return new MqttUnsubAckMessage(unsubAck.fixedHeader(), new MqttMessageIdAndPropertiesVariableHeader(
                    header.messageId(), withoutDiagnostics(header.properties())), unsubAck.payload());
        }
        if (message.variableHeader() instanceof MqttReasonCodeAndPropertiesVariableHeader header) {
            return new MqttMessage(message.fixedHeader(), new MqttReasonCodeAndPropertiesVariableHeader(
                    header.reasonCode(), withoutDiagnostics(header.properties())));
        }
        return message;
    }

    private static MqttProperties withoutDiagnostics(MqttProperties source) {
        if (source == null) {
            return MqttProperties.NO_PROPERTIES;
        }
        MqttProperties result = new MqttProperties();
        for (MqttProperties.MqttProperty<?> property : source.listAll()) {
            if (property.propertyId() != MqttProperties.MqttPropertyType.REASON_STRING.value()
                    && property.propertyId() != MqttProperties.MqttPropertyType.USER_PROPERTY.value()) {
                result.add(property);
            }
        }
        return result.listAll().isEmpty() ? MqttProperties.NO_PROPERTIES : result;
    }

    /**
     * 创建 PINGREQ 消息
     *
     * @return PINGREQ 消息
     */
    public static MqttMessage pingMessage() {
        return new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGREQ, false, MqttQoS.AT_MOST_ONCE, false, 0));
    }

    /**
     * PINGRESP 消息
     *
     * @return PINGRESP 消息
     */
    public static MqttMessage pongMessage() {
        return new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGRESP, false, MqttQoS.AT_MOST_ONCE, false, 0));
    }

}
