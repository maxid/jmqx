package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import plus.jmqx.broker.mqtt.MqttConfiguration;

/**
 * 服务端 MQTT 5 能力集（每次 CONNECT 从配置派生）
 *
 * @author maxid
 * @since 2026/12/3
 */
public record ServerCapabilities(
        int maximumPacketSize,
        int receiveMaximum,
        int maximumQos,
        int topicAliasMaximum,
        Long serverKeepAliveSeconds,
        boolean retainAvailable,
        boolean sharedSubscriptionAvailable) {

    private static final Logger log = LoggerFactory.getLogger(ServerCapabilities.class);

    public static final int DEFAULT_MAXIMUM_PACKET_SIZE = 4194304;
    public static final int DEFAULT_RECEIVE_MAXIMUM    = 65535;
    public static final int DEFAULT_MAXIMUM_QOS        = 2;
    public static final int DEFAULT_TOPIC_ALIAS_MAXIMUM = 16;
    public static final int MAX_KEEP_ALIVE_SECONDS     = 65535;

    /**
     * 从配置派生并归一化能力值
     *
     * @param config MQTT 配置
     * @return 服务端能力
     */
    public static ServerCapabilities from(MqttConfiguration config) {
        MqttConfiguration cfg = config == null ? new MqttConfiguration() : config;
        return new ServerCapabilities(
                normalizePacketSize(cfg.getMessageMaxSize()),
                normalizeReceiveMaximum(cfg.getReceiveMaximum()),
                normalizeMaximumQos(cfg.getMaximumQos()),
                normalizeTopicAliasMaximum(cfg.getTopicAliasMaximum()),
                normalizeKeepAlive(cfg.getServerKeepAliveSeconds()),
                true,
                false);
    }

    /**
     * 默认能力（旧 CONNACK 入口兼容）
     *
     * @return 默认能力
     */
    public static ServerCapabilities defaults() {
        return from(new MqttConfiguration());
    }

    /**
     * 生成 CONNACK 能力属性；不含 Assigned Client Identifier / Session Expiry
     *
     * @return CONNACK 属性
     */
    public MqttProperties toConnackProperties() {
        MqttProperties properties = new MqttProperties();
        properties.add(integer(MqttProperties.MqttPropertyType.MAXIMUM_QOS, maximumQos));
        properties.add(integer(MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE, maximumPacketSize));
        properties.add(integer(MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM, receiveMaximum));
        properties.add(integer(MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM, topicAliasMaximum));
        properties.add(integer(MqttProperties.MqttPropertyType.RETAIN_AVAILABLE, retainAvailable ? 1 : 0));
        properties.add(integer(MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE,
                sharedSubscriptionAvailable ? 1 : 0));
        if (serverKeepAliveSeconds != null) {
            properties.add(integer(MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE,
                    serverKeepAliveSeconds.intValue()));
        }
        return properties;
    }

    private static MqttProperties.IntegerProperty integer(MqttProperties.MqttPropertyType type, int value) {
        return new MqttProperties.IntegerProperty(type.value(), value);
    }

    private static int normalizePacketSize(Integer value) {
        if (value == null || value <= 0) {
            if (value != null) {
                log.warn("invalid messageMaxSize={}, fallback to {}", value, DEFAULT_MAXIMUM_PACKET_SIZE);
            }
            return DEFAULT_MAXIMUM_PACKET_SIZE;
        }
        return value;
    }

    private static int normalizeReceiveMaximum(Integer value) {
        if (value == null || value < 1 || value > DEFAULT_RECEIVE_MAXIMUM) {
            if (value != null) {
                log.warn("invalid receiveMaximum={}, fallback to {}", value, DEFAULT_RECEIVE_MAXIMUM);
            }
            return DEFAULT_RECEIVE_MAXIMUM;
        }
        return value;
    }

    private static int normalizeMaximumQos(Integer value) {
        if (value == null || value < 0 || value > 2) {
            if (value != null) {
                log.warn("invalid maximumQos={}, fallback to {}", value, DEFAULT_MAXIMUM_QOS);
            }
            return DEFAULT_MAXIMUM_QOS;
        }
        return value;
    }

    private static int normalizeTopicAliasMaximum(Integer value) {
        if (value == null || value < 0) {
            if (value != null) {
                log.warn("invalid topicAliasMaximum={}, fallback to {}", value, DEFAULT_TOPIC_ALIAS_MAXIMUM);
            }
            return DEFAULT_TOPIC_ALIAS_MAXIMUM;
        }
        return Math.min(value, DEFAULT_RECEIVE_MAXIMUM);
    }

    private static Long normalizeKeepAlive(Long value) {
        if (value == null || value < 0) {
            return null;
        }
        return Math.min(value, MAX_KEEP_ALIVE_SECONDS);
    }
}
