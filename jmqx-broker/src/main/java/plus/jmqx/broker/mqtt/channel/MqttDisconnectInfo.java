package plus.jmqx.broker.mqtt.channel;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;

/**
 * DISCONNECT 报文意图（原因码与会话过期覆盖）
 *
 * @param reasonCode            DISCONNECT 原因码
 * @param sessionExpiryOverride DISCONNECT 中的 Session Expiry（可空）
 * @author maxid
 * @since 2026/12/3
 */
public record MqttDisconnectInfo(byte reasonCode, Long sessionExpiryOverride) {

    /**
     * 从 DISCONNECT 报文解析意图
     *
     * @param message DISCONNECT 报文
     * @return 报文意图
     */
    public static MqttDisconnectInfo from(MqttMessage message) {
        byte reasonCode = 0x00;
        MqttProperties properties = MqttProperties.NO_PROPERTIES;
        Object header = message.variableHeader();
        if (header instanceof MqttReasonCodeAndPropertiesVariableHeader h) {
            reasonCode = h.reasonCode();
            properties = h.properties();
        }
        Long expiry = MqttPropertiesUtils.getUnsignedInt(
                properties, MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL);
        return new MqttDisconnectInfo(reasonCode, expiry);
    }

    /**
     * CONNECT 已声明 Session Expiry=0 时，DISCONNECT 不得再改为非零值。
     *
     * @param connectSessionExpiry CONNECT 原始声明
     * @return true 表示协议错误
     */
    public boolean hasInvalidSessionExpiry(long connectSessionExpiry) {
        return connectSessionExpiry == 0 && sessionExpiryOverride != null && sessionExpiryOverride > 0;
    }
}
