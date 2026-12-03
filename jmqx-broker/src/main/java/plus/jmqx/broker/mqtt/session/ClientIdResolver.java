package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.mqtt.registry.SessionRegistry;

import java.util.UUID;

/**
 * 空 clientId 解析与服务端分配
 *
 * @author maxid
 * @since 2026/12/2
 */
public final class ClientIdResolver {

    private ClientIdResolver() {
    }

    /**
     * 解析 clientId
     *
     * @param rawClientId 原始 clientId
     * @param version     MQTT 版本
     * @param cleanStart  cleanStart / cleanSession
     * @param prefix      分配前缀
     * @param registry    会话注册中心（用于冲突检查）
     * @return 解析结果
     */
    public static Result resolve(String rawClientId, MqttVersion version, boolean cleanStart,
                                 String prefix, SessionRegistry registry) {
        if (rawClientId != null && !rawClientId.isEmpty()) {
            return new Result(rawClientId, null, null);
        }
        if (version == MqttVersion.MQTT_5) {
            if (!cleanStart) {
                return new Result(null, null, MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID);
            }
            String assigned = generate(prefix, registry);
            return new Result(assigned, assigned, null);
        }
        if (version == MqttVersion.MQTT_3_1_1) {
            if (!cleanStart) {
                return new Result(null, null, MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED);
            }
            return new Result(generate(prefix, registry), null, null);
        }
        return new Result(null, null, MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED);
    }

    private static String generate(String prefix, SessionRegistry registry) {
        String realPrefix = prefix == null || prefix.isEmpty() ? "jmqx-" : prefix;
        for (int i = 0; i < 10; i++) {
            String id = realPrefix + UUID.randomUUID().toString().replace("-", "");
            if (registry == null || registry.get(id) == null) {
                return id;
            }
        }
        throw new IllegalStateException("unable to allocate unique clientId");
    }

    /**
     * 解析结果
     *
     * @param clientId         最终 clientId
     * @param assignedClientId 需要回传的 Assigned Client Identifier（v3 为 null）
     * @param rejectCode       拒绝返回码（成功为 null）
     */
    public record Result(String clientId, String assignedClientId, MqttConnectReturnCode rejectCode) {
    }

}
