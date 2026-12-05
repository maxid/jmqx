package plus.jmqx.broker.mqtt.message;

import java.util.Objects;

/**
 * MQTT 5 User Property 键值对（保留顺序与重复 key）
 *
 * @param key   键
 * @param value 值
 * @author maxid
 * @since 2026/12/5
 */
public record UserPropertyPair(String key, String value) {

    /**
     * 校验键值非空
     */
    public UserPropertyPair {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
    }
}
