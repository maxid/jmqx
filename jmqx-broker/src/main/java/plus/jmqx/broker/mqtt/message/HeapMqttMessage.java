package plus.jmqx.broker.mqtt.message;

import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.HashMap;
import java.util.Map;

/**
 * 集群间 MQTT 消息
 * <p>
 * {@code properties} 使用可被 Jackson 序列化的 {@link PublishProperties} 值对象，
 * 而非 Netty 的 {@code MqttProperties}：后者含有抽象类型属性项，跨节点反序列化会失败。
 *
 * @author maxid
 * @since 2025/4/16 17:35
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class HeapMqttMessage {

    private long timestamp;

    private String clientId;

    private String topic;

    private int qos;

    private boolean retain;

    private Object message;

    private PublishProperties properties;

    /**
     * 共享组名（PUBLISH_SHARED 使用）。
     */
    private String shareName;

    /**
     * 共享基础主题过滤器（PUBLISH_SHARED 使用）。
     */
    private String shareFilter;

    /**
     * 获取消息关键字段映射
     * <p>
     * 仅用于本地逻辑，不参与集群序列化，避免重复写入集群报文。
     *
     * @return 关键字段映射
     */
    @JsonIgnore
    public Map<String, Object> getKeyMap() {
        Map<String, Object> keys = new HashMap<>(5);
        keys.put("clientId", this.clientId);
        keys.put("topic", this.topic);
        keys.put("qos", this.qos);
        keys.put("retain", this.retain);
        keys.put("msg", message);
        return keys;
    }

}
