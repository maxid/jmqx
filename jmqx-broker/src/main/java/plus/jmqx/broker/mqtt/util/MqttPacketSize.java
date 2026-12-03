package plus.jmqx.broker.mqtt.util;

import io.netty.buffer.ByteBufUtil;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttVersion;

import java.util.List;

/**
 * MQTT 报文编码后大小计算（与 Netty MqttEncoder 对齐）
 *
 * @author maxid
 * @since 2026/12/3
 */
public final class MqttPacketSize {

    /**
     * MQTT Variable Byte Integer 可表示的最大值（4 字节编码上限）
     */
    private static final int MAX_VARIABLE_LENGTH = 268435455;

    private MqttPacketSize() {
    }

    /**
     * 计算 PUBLISH 编码后字节数
     *
     * @param message         发布消息
     * @param protocolVersion 目标协议版本
     * @return 字节数
     * @throws IllegalArgumentException 属性 id 未知、长度为负，或 Variable Byte Integer
     *                                  超过 MQTT 上限 {@value #MAX_VARIABLE_LENGTH}
     */
    public static int publishSize(MqttPublishMessage message, byte protocolVersion) {
        MqttPublishVariableHeader header = message.variableHeader();
        int variableHeader = 2 + ByteBufUtil.utf8Bytes(header.topicName())
                + (message.fixedHeader().qosLevel().value() > 0 ? 2 : 0)
                + propertiesSize(header.properties(), protocolVersion);
        return packetSize(variableHeader + message.payload().readableBytes());
    }

    /**
     * 计算 CONNACK 编码后字节数
     *
     * @param message         CONNACK
     * @param protocolVersion 目标协议版本
     * @return 字节数
     * @throws IllegalArgumentException 属性 id 未知、长度为负，或 Variable Byte Integer
     *                                  超过 MQTT 上限 {@value #MAX_VARIABLE_LENGTH}
     */
    public static int connAckSize(MqttConnAckMessage message, byte protocolVersion) {
        int properties = propertiesSize(message.variableHeader().properties(), protocolVersion);
        return packetSize(2 + properties);
    }

    private static int packetSize(int variablePart) {
        return 1 + variableLengthSize(variablePart) + variablePart;
    }

    private static int propertiesSize(MqttProperties properties, byte protocolVersion) {
        if (protocolVersion != MqttVersion.MQTT_5.protocolLevel()) {
            return 0;
        }
        int encoded = 0;
        if (properties != null) {
            for (MqttProperties.MqttProperty<?> property : properties.listAll()) {
                MqttProperties.MqttPropertyType type =
                        MqttProperties.MqttPropertyType.valueOf(property.propertyId());
                int idSize = variableLengthSize(property.propertyId());
                switch (type) {
                    case PAYLOAD_FORMAT_INDICATOR:
                    case REQUEST_PROBLEM_INFORMATION:
                    case REQUEST_RESPONSE_INFORMATION:
                    case MAXIMUM_QOS:
                    case RETAIN_AVAILABLE:
                    case WILDCARD_SUBSCRIPTION_AVAILABLE:
                    case SUBSCRIPTION_IDENTIFIER_AVAILABLE:
                    case SHARED_SUBSCRIPTION_AVAILABLE:
                        encoded += idSize + 1;
                        break;
                    case SERVER_KEEP_ALIVE:
                    case RECEIVE_MAXIMUM:
                    case TOPIC_ALIAS_MAXIMUM:
                    case TOPIC_ALIAS:
                        encoded += idSize + 2;
                        break;
                    case PUBLICATION_EXPIRY_INTERVAL:
                    case SESSION_EXPIRY_INTERVAL:
                    case WILL_DELAY_INTERVAL:
                    case MAXIMUM_PACKET_SIZE:
                        encoded += idSize + 4;
                        break;
                    case SUBSCRIPTION_IDENTIFIER:
                        encoded += idSize + variableLengthSize(
                                ((MqttProperties.IntegerProperty) property).value());
                        break;
                    case CONTENT_TYPE:
                    case RESPONSE_TOPIC:
                    case ASSIGNED_CLIENT_IDENTIFIER:
                    case AUTHENTICATION_METHOD:
                    case RESPONSE_INFORMATION:
                    case SERVER_REFERENCE:
                    case REASON_STRING:
                        encoded += idSize + 2 + utf8BytesOrZero(
                                ((MqttProperties.StringProperty) property).value());
                        break;
                    case USER_PROPERTY:
                        List<MqttProperties.StringPair> pairs =
                                ((MqttProperties.UserProperties) property).value();
                        for (MqttProperties.StringPair pair : pairs) {
                            encoded += idSize + 2 + utf8BytesOrZero(pair.key)
                                    + 2 + utf8BytesOrZero(pair.value);
                        }
                        break;
                    case CORRELATION_DATA:
                    case AUTHENTICATION_DATA:
                        encoded += idSize + 2 + ((MqttProperties.BinaryProperty) property).value().length;
                        break;
                    default:
                        throw new IllegalArgumentException("unknown MQTT property: " + type);
                }
            }
        }
        // v5 即使属性为空也会编码一个 0 长度的 Variable Byte Integer
        return variableLengthSize(encoded) + encoded;
    }

    /**
     * Variable Byte Integer 编码长度
     *
     * @param value 值
     * @return 1..4
     * @throws IllegalArgumentException 值为负或超过 MQTT 上限 {@value #MAX_VARIABLE_LENGTH}
     */
    static int variableLengthSize(int value) {
        if (value < 0) {
            throw new IllegalArgumentException("negative length: " + value);
        }
        if (value > MAX_VARIABLE_LENGTH) {
            throw new IllegalArgumentException("variable byte integer out of range: " + value);
        }
        if (value < 128) {
            return 1;
        }
        if (value < 16384) {
            return 2;
        }
        if (value < 2097152) {
            return 3;
        }
        return 4;
    }

    /**
     * 计算 UTF-8 字节数，null 按零长度处理（与 Netty 编码器对齐）
     *
     * @param value 字符串
     * @return 字节数
     */
    private static int utf8BytesOrZero(String value) {
        return value == null ? 0 : ByteBufUtil.utf8Bytes(value);
    }
}
