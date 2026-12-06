package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import plus.jmqx.broker.mqtt.MqttConfiguration;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 服务端 MQTT 5 能力集（每次 CONNECT 从配置派生）
 *
 * <p>{@code sharedSubscriptionAvailable}、{@code wildcardSubscriptionAvailable} 与
 * {@code subscriptionIdentifierAvailable} 在 {@link #DEFAULTS} 与
 * {@link #from(MqttConfiguration)} 中固定为 {@code true}，不从配置派生。</p>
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
        boolean sharedSubscriptionAvailable,
        boolean wildcardSubscriptionAvailable,
        boolean subscriptionIdentifierAvailable) {

    /**
     * 7 参数便捷构造器：保留给向后兼容与测试使用，两个新能力固定为 {@code true}。
     *
     * <p>新生产代码应使用 {@link #from(MqttConfiguration)}；测试可直接使用 9 参数规范构造器
     * 以覆盖能力开关的取值。</p>
     */
    public ServerCapabilities(int maximumPacketSize, int receiveMaximum, int maximumQos,
                              int topicAliasMaximum, Long serverKeepAliveSeconds,
                              boolean retainAvailable, boolean sharedSubscriptionAvailable) {
        this(maximumPacketSize, receiveMaximum, maximumQos, topicAliasMaximum,
                serverKeepAliveSeconds, retainAvailable, sharedSubscriptionAvailable, true, true);
    }

    private static final Logger log = LoggerFactory.getLogger(ServerCapabilities.class);
    private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

    public static final int DEFAULT_RECEIVE_MAXIMUM     = 65535;
    public static final int DEFAULT_MAXIMUM_QOS         = 2;
    public static final int DEFAULT_TOPIC_ALIAS_MAXIMUM = 16;
    public static final int MAX_TOPIC_ALIAS_MAXIMUM     = 65535;
    public static final int MAX_KEEP_ALIVE_SECONDS      = 65535;

    private static final ServerCapabilities DEFAULTS = new ServerCapabilities(
            MqttConfiguration.DEFAULT_MESSAGE_MAX_SIZE,
            DEFAULT_RECEIVE_MAXIMUM,
            DEFAULT_MAXIMUM_QOS,
            DEFAULT_TOPIC_ALIAS_MAXIMUM,
            null,
            true,
            true,
            true,
            true);

    /**
     * 从配置派生并归一化能力值
     *
     * @param config MQTT 配置
     * @return 服务端能力
     */
    public static ServerCapabilities from(MqttConfiguration config) {
        if (config == null) {
            return DEFAULTS;
        }
        return new ServerCapabilities(
                normalizePacketSize(config.getMessageMaxSize()),
                normalizeReceiveMaximum(config.getReceiveMaximum()),
                normalizeMaximumQos(config.getMaximumQos()),
                normalizeTopicAliasMaximum(config.getTopicAliasMaximum()),
                normalizeKeepAlive(config.getServerKeepAliveSeconds()),
                true,
                true,
                true,
                true);
    }

    /**
     * 默认能力：由默认配置派生的能力集，供旧版 4 参数 CONNACK 重载使用。
     *
     * @return 默认能力
     */
    public static ServerCapabilities defaults() {
        return DEFAULTS;
    }

    /**
     * 生成 CONNACK 能力属性；不含 Assigned Client Identifier / Session Expiry。
     *
     * <p>按 MQTT 5 §3.2.2.3.4，CONNACK 中缺少 Maximum QoS 即表示 2；
     * 因此仅在 {@code maximumQos < 2} 时下发该属性，避免协议错误。</p>
     *
     * @return CONNACK 属性
     */
    public MqttProperties toConnackProperties() {
        MqttProperties properties = new MqttProperties();
        if (maximumQos < 2) {
            properties.add(integer(MqttProperties.MqttPropertyType.MAXIMUM_QOS, maximumQos));
        }
        properties.add(integer(MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE, maximumPacketSize));
        properties.add(integer(MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM, receiveMaximum));
        properties.add(integer(MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM, topicAliasMaximum));
        properties.add(integer(MqttProperties.MqttPropertyType.RETAIN_AVAILABLE, retainAvailable ? 1 : 0));
        properties.add(integer(MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE,
                sharedSubscriptionAvailable ? 1 : 0));
        properties.add(integer(MqttProperties.MqttPropertyType.WILDCARD_SUBSCRIPTION_AVAILABLE,
                wildcardSubscriptionAvailable ? 1 : 0));
        properties.add(integer(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER_AVAILABLE,
                subscriptionIdentifierAvailable ? 1 : 0));
        if (serverKeepAliveSeconds != null) {
            properties.add(integer(MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE,
                    serverKeepAliveSeconds.intValue()));
        }
        return properties;
    }

    private static MqttProperties.IntegerProperty integer(MqttProperties.MqttPropertyType type, int value) {
        return new MqttProperties.IntegerProperty(type.value(), value);
    }

    private static void warnOnce(String key, String message) {
        if (WARNED.add(key)) {
            log.warn(message);
        }
    }

    private static int normalizePacketSize(Integer value) {
        if (value == null || value <= 0) {
            if (value != null) {
                warnOnce("messageMaxSize=" + value, "invalid messageMaxSize=" + value
                        + ", fallback to " + MqttConfiguration.DEFAULT_MESSAGE_MAX_SIZE);
            }
            return MqttConfiguration.DEFAULT_MESSAGE_MAX_SIZE;
        }
        return value;
    }

    private static int normalizeReceiveMaximum(Integer value) {
        if (value == null || value < 1 || value > DEFAULT_RECEIVE_MAXIMUM) {
            if (value != null) {
                warnOnce("receiveMaximum=" + value, "invalid receiveMaximum=" + value
                        + ", fallback to " + DEFAULT_RECEIVE_MAXIMUM);
            }
            return DEFAULT_RECEIVE_MAXIMUM;
        }
        return value;
    }

    private static int normalizeMaximumQos(Integer value) {
        if (value == null || value < 0 || value > 2) {
            if (value != null) {
                warnOnce("maximumQos=" + value, "invalid maximumQos=" + value
                        + ", fallback to " + DEFAULT_MAXIMUM_QOS);
            }
            return DEFAULT_MAXIMUM_QOS;
        }
        return value;
    }

    private static int normalizeTopicAliasMaximum(Integer value) {
        if (value == null || value < 0) {
            if (value != null) {
                warnOnce("topicAliasMaximum=" + value, "invalid topicAliasMaximum=" + value
                        + ", fallback to " + DEFAULT_TOPIC_ALIAS_MAXIMUM);
            }
            return DEFAULT_TOPIC_ALIAS_MAXIMUM;
        }
        if (value > MAX_TOPIC_ALIAS_MAXIMUM) {
            warnOnce("topicAliasMaximum=" + value, "topicAliasMaximum=" + value
                    + " exceeds " + MAX_TOPIC_ALIAS_MAXIMUM + ", clamped");
            return MAX_TOPIC_ALIAS_MAXIMUM;
        }
        return value;
    }

    private static Long normalizeKeepAlive(Long value) {
        if (value == null) {
            return null;
        }
        if (value < 0) {
            warnOnce("serverKeepAliveSeconds=" + value, "invalid serverKeepAliveSeconds=" + value
                    + ", fallback to null");
            return null;
        }
        if (value > MAX_KEEP_ALIVE_SECONDS) {
            warnOnce("serverKeepAliveSeconds=" + value, "serverKeepAliveSeconds=" + value
                    + " exceeds " + MAX_KEEP_ALIVE_SECONDS + ", clamped");
            return (long) MAX_KEEP_ALIVE_SECONDS;
        }
        return value;
    }
}
