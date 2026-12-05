package plus.jmqx.broker.mqtt.message;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

/**
 * MQTT 5 User Property 键值对（保留顺序与重复 key）
 *
 * @param key   键
 * @param value 值
 * @author maxid
 * @since 2026/12/5
 */
public record UserPropertyPair(
        @JsonProperty("key") String key,
        @JsonProperty("value") String value) {

    /**
     * 校验键值非空
     * <p>
     * 项目使用的 Jackson 2.11 尚未支持 record 构造器推断，显式标注创建器，
     * 保证标准 mapper 也能序列化/反序列化该值对象。
     */
    @JsonCreator
    public UserPropertyPair {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
    }
}
