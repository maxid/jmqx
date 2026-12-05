package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.config.Configuration;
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

    private static final Map<Integer, String> DEFAULT_REASONS = Map.ofEntries(
            Map.entry(0x80, "Unspecified error"),
            Map.entry(0x81, "Malformed Packet"),
            Map.entry(0x82, "Protocol error"),
            Map.entry(0x83, "Implementation specific error"),
            Map.entry(0x84, "Unsupported Protocol Version"),
            Map.entry(0x85, "Client Identifier not valid"),
            Map.entry(0x86, "Bad User Name or Password"),
            Map.entry(0x87, "Not authorized"),
            Map.entry(0x88, "Server unavailable"),
            Map.entry(0x89, "Server busy"),
            Map.entry(0x8A, "Banned"),
            Map.entry(0x8B, "Server shutting down"),
            Map.entry(0x8C, "Bad authentication method"),
            Map.entry(0x8D, "Keep Alive timeout"),
            Map.entry(0x8E, "Session taken over"),
            Map.entry(0x8F, "Topic Filter invalid"),
            Map.entry(0x90, "Topic Name invalid"),
            Map.entry(0x91, "Packet Identifier in use"),
            Map.entry(0x92, "Packet Identifier not found"),
            Map.entry(0x93, "Receive Maximum exceeded"),
            Map.entry(0x94, "Topic Alias invalid"),
            Map.entry(0x95, "Packet too large"),
            Map.entry(0x96, "Message rate too high"),
            Map.entry(0x97, "Quota exceeded"),
            Map.entry(0x98, "Administrative action"),
            Map.entry(0x99, "Payload format invalid"),
            Map.entry(0x9A, "Retain not supported"),
            Map.entry(0x9B, "QoS not supported"),
            Map.entry(0x9C, "Use another server"),
            Map.entry(0x9D, "Server moved"),
            Map.entry(0x9E, "Shared Subscriptions not supported"),
            Map.entry(0x9F, "Connection rate exceeded"),
            Map.entry(0xA0, "Maximum connect time"),
            Map.entry(0xA1, "Subscription Identifiers not supported"),
            Map.entry(0xA2, "Wildcard Subscriptions not supported"));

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
                                       int reasonCode, Configuration config) {
        int code = reasonCode & 0xFF;
        if (protocolVersion != MqttVersion.MQTT_5.protocolLevel() || code < 0x80) {
            return MqttProperties.NO_PROPERTIES;
        }
        if (connection != null && !connection.isRequestProblemInformation()) {
            return MqttProperties.NO_PROPERTIES;
        }
        MqttConfiguration mqttConfig = config instanceof MqttConfiguration cfg ? cfg : null;
        return buildInternal(code, mqttConfig);
    }

    /**
     * 构造 CONNACK/DISCONNECT 诊断属性（不受 Request Problem Information 限制）
     *
     * @param protocolVersion 协议版本
     * @param reasonCode      原因码
     * @param config          配置
     * @return 属性；成功路径或 v3 返回空属性
     */
    public static MqttProperties buildAlways(byte protocolVersion, int reasonCode,
                                             Configuration config) {
        int code = reasonCode & 0xFF;
        if (protocolVersion != MqttVersion.MQTT_5.protocolLevel() || code < 0x80) {
            return MqttProperties.NO_PROPERTIES;
        }
        MqttConfiguration mqttConfig = config instanceof MqttConfiguration cfg ? cfg : null;
        return buildInternal(code, mqttConfig);
    }

    private static MqttProperties buildInternal(int reasonCode, MqttConfiguration config) {
        MqttProperties properties = new MqttProperties();
        if (config != null && config.isReasonStringEnabled()) {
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
        // Netty 4.1.119 的 isEmpty() 只统计 props、忽略 userProperties；
        // 这里用 listAll() 判断，避免仅含 User Property 时被误判为空。
        return properties.listAll().isEmpty() ? MqttProperties.NO_PROPERTIES : properties;
    }
}
