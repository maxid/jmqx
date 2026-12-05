package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;

import java.util.Map;

/**
 * 控制包诊断属性构造
 *
 * @author maxid
 * @since 2026/12/5
 */
public final class ReasonProperties {

    private static final Map<Integer, String> DEFAULT_REASONS = Map.of(
            0x80, "Unspecified error",
            0x82, "Protocol error",
            0x87, "Not authorized",
            0x90, "Topic Name invalid",
            0x92, "Packet Identifier not found",
            0x93, "Receive Maximum exceeded",
            0x97, "Quota exceeded");

    private ReasonProperties() {
    }

    /**
     * 构造 PUBACK/PUBREC/PUBREL/PUBCOMP/SUBACK/UNSUBACK 诊断属性
     *
     * @param connection      来源连接，可空
     * @param protocolVersion 协议版本
     * @param reasonCode      原因码
     * @param config          配置
     * @return 属性；成功路径或 v3 返回空属性
     */
    public static MqttProperties build(MqttConnection connection, byte protocolVersion,
                                       int reasonCode, MqttConfiguration config) {
        if (protocolVersion != MqttVersion.MQTT_5.protocolLevel() || reasonCode < 0x80) {
            return MqttProperties.NO_PROPERTIES;
        }
        if (connection != null && !connection.isRequestProblemInformation()) {
            return MqttProperties.NO_PROPERTIES;
        }
        return buildInternal(reasonCode, config);
    }

    /**
     * 构造 CONNACK/DISCONNECT 诊断属性（不受 Request Problem Information 限制）
     *
     * @param connection      来源连接，可空（保留参数以便未来扩展）
     * @param protocolVersion 协议版本
     * @param reasonCode      原因码
     * @param config          配置
     * @return 属性；成功路径或 v3 返回空属性
     */
    public static MqttProperties buildAlways(MqttConnection connection, byte protocolVersion,
                                             int reasonCode, MqttConfiguration config) {
        if (protocolVersion != MqttVersion.MQTT_5.protocolLevel() || reasonCode < 0x80) {
            return MqttProperties.NO_PROPERTIES;
        }
        return buildInternal(reasonCode, config);
    }

    private static MqttProperties buildInternal(int reasonCode, MqttConfiguration config) {
        MqttProperties properties = new MqttProperties();
        if (config != null && Boolean.TRUE.equals(config.getReasonStringEnabled())) {
            String text = config.getReasonStrings() == null ? null : config.getReasonStrings().get(reasonCode);
            if (text == null) {
                text = DEFAULT_REASONS.get(reasonCode);
            }
            if (text != null) {
                properties.add(new MqttProperties.StringProperty(
                        MqttProperties.MqttPropertyType.REASON_STRING.value(), text));
            }
        }
        if (config != null && config.getServerUserProperties() != null) {
            config.getServerUserProperties().forEach((key, value) -> properties.add(
                    new MqttProperties.UserProperty(key, value)));
        }
        return properties;
    }
}
