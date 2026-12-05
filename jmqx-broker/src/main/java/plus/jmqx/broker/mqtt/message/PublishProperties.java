package plus.jmqx.broker.mqtt.message;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import plus.jmqx.broker.mqtt.util.MessageExpiry;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 可持久化的 MQTT 5 PUBLISH 属性
 * <p>
 * 仅包含允许跨连接/离线保存的属性；Topic Alias 等连接级属性不进入该模型。
 *
 * @author maxid
 * @since 2026/12/5
 */
public final class PublishProperties {

    private final Integer payloadFormat;
    private final String contentType;
    private final String responseTopic;
    private final byte[] correlationData;
    private final List<UserPropertyPair> userProperties;
    private final Long expiryAtMillis;
    private final List<Integer> subscriptionIdentifiers;

    /**
     * 构造属性对象（做防御性拷贝）
     * <p>
     * 显式标注 Jackson 构造器，使该值对象可作为集群消息属性跨节点反序列化。
     */
    @JsonCreator
    public PublishProperties(
            @JsonProperty("payloadFormat") Integer payloadFormat,
            @JsonProperty("contentType") String contentType,
            @JsonProperty("responseTopic") String responseTopic,
            @JsonProperty("correlationData") byte[] correlationData,
            @JsonProperty("userProperties")
            @JsonDeserialize(contentUsing = UserPropertyPairDeserializer.class)
            List<UserPropertyPair> userProperties,
            @JsonProperty("expiryAtMillis") Long expiryAtMillis,
            @JsonProperty("subscriptionIdentifiers") List<Integer> subscriptionIdentifiers) {
        this.payloadFormat = payloadFormat;
        this.contentType = contentType;
        this.responseTopic = responseTopic;
        this.correlationData = correlationData == null ? null : Arrays.copyOf(correlationData, correlationData.length);
        this.userProperties = userProperties == null ? List.of() : List.copyOf(userProperties);
        this.expiryAtMillis = expiryAtMillis;
        this.subscriptionIdentifiers = subscriptionIdentifiers == null
                ? List.of() : List.copyOf(subscriptionIdentifiers);
    }

    /**
     * 从入站 PUBLISH 解析属性
     *
     * @param message          发布消息
     * @param receivedAtMillis 接收时刻
     * @return 属性对象
     */
    public static PublishProperties fromPublish(MqttPublishMessage message, long receivedAtMillis) {
        MqttPublishVariableHeader header = message.variableHeader();
        MqttProperties properties = header == null ? null : header.properties();
        Integer interval = MqttPropertiesUtils.getInt(
                properties, MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL);
        return new PublishProperties(
                MqttPropertiesUtils.getInt(properties,
                        MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR),
                MqttPropertiesUtils.getString(properties,
                        MqttProperties.MqttPropertyType.CONTENT_TYPE),
                MqttPropertiesUtils.getString(properties,
                        MqttProperties.MqttPropertyType.RESPONSE_TOPIC),
                MqttPropertiesUtils.getBinary(properties,
                        MqttProperties.MqttPropertyType.CORRELATION_DATA),
                userProperties(properties),
                MessageExpiry.expiryAt(interval, receivedAtMillis),
                subscriptionIdentifiers(properties));
    }

    /**
     * 从 Will 构造属性，过期时间从实际发布时刻起算
     *
     * @param will             遗愿
     * @param publishedAtMillis 发布时刻
     * @return 属性对象
     */
    public static PublishProperties fromWill(MqttSession.Will will, long publishedAtMillis) {
        List<UserPropertyPair> user = new ArrayList<>();
        if (will.getUserProperties() != null) {
            will.getUserProperties().forEach((key, value) -> user.add(new UserPropertyPair(key, value)));
        }
        return new PublishProperties(
                will.getPayloadFormat() == null ? null : will.getPayloadFormat().intValue(),
                will.getContentType(),
                will.getResponseTopic(),
                will.getCorrelationData(),
                user,
                MessageExpiry.expiryAt(will.getMessageExpiryInterval(), publishedAtMillis),
                List.of());
    }

    /**
     * 旧字段回退构造
     *
     * @param userPropertiesJson      用户属性 JSON
     * @param subscriptionIdentifiers 订阅标识
     * @return 属性对象
     */
    public static PublishProperties ofLegacy(String userPropertiesJson,
                                             List<Integer> subscriptionIdentifiers) {
        List<UserPropertyPair> user = new ArrayList<>();
        if (userPropertiesJson != null && !userPropertiesJson.isEmpty()) {
            Map<String, String> map = JacksonUtil.json2Map(userPropertiesJson, String.class, String.class);
            if (map != null) {
                map.forEach((key, value) -> user.add(new UserPropertyPair(key, value)));
            }
        }
        return new PublishProperties(null, null, null, null, user, null, subscriptionIdentifiers);
    }

    private static List<UserPropertyPair> userProperties(MqttProperties properties) {
        if (properties == null) {
            return List.of();
        }
        List<UserPropertyPair> result = new ArrayList<>();
        for (MqttProperties.MqttProperty<?> property : properties.getProperties(
                MqttProperties.MqttPropertyType.USER_PROPERTY.value())) {
            if (property instanceof MqttProperties.UserProperty userProperty) {
                result.add(new UserPropertyPair(userProperty.value().key, userProperty.value().value));
            }
        }
        return result;
    }

    private static List<Integer> subscriptionIdentifiers(MqttProperties properties) {
        if (properties == null) {
            return List.of();
        }
        List<Integer> result = new ArrayList<>();
        for (MqttProperties.MqttProperty<?> property : properties.getProperties(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())) {
            if (property instanceof MqttProperties.IntegerProperty integerProperty) {
                result.add(integerProperty.value());
            }
        }
        return result;
    }

    /**
     * 返回替换过期时间的副本
     */
    public PublishProperties withExpiryAt(Long expiryAtMillis) {
        return new PublishProperties(payloadFormat, contentType, responseTopic, correlationData,
                userProperties, expiryAtMillis, subscriptionIdentifiers);
    }

    /**
     * 返回替换订阅标识的副本
     */
    public PublishProperties withSubscriptionIdentifiers(List<Integer> identifiers) {
        return new PublishProperties(payloadFormat, contentType, responseTopic, correlationData,
                userProperties, expiryAtMillis, identifiers);
    }

    /**
     * 剩余秒数；null=不过期
     */
    public Long remainingSeconds(long nowMillis) {
        return MessageExpiry.remainingSeconds(expiryAtMillis, nowMillis);
    }

    /**
     * 是否已过期
     */
    public boolean expired(long nowMillis) {
        return MessageExpiry.expired(expiryAtMillis, nowMillis);
    }

    /**
     * 构造下发属性
     * <p>
     * 输出全部可持久化属性、自身 {@code subscriptionIdentifiers}，最后追加 {@code extras}。
     *
     * @param nowMillis 当前时刻
     * @param extras    追加属性（如额外的 Subscription Identifier），可空
     * @return MQTT 属性
     */
    public MqttProperties toDeliveryProperties(long nowMillis, MqttProperties extras) {
        MqttProperties result = new MqttProperties();
        if (payloadFormat != null) {
            result.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), payloadFormat));
        }
        if (contentType != null) {
            result.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), contentType));
        }
        if (responseTopic != null) {
            result.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), responseTopic));
        }
        if (correlationData != null) {
            result.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.CORRELATION_DATA.value(),
                    Arrays.copyOf(correlationData, correlationData.length)));
        }
        for (UserPropertyPair pair : userProperties) {
            result.add(new MqttProperties.UserProperty(pair.key(), pair.value()));
        }
        Long remaining = MessageExpiry.remainingSeconds(expiryAtMillis, nowMillis);
        if (remaining != null) {
            // 保留 4 字节无符号位模式：Netty 以 writeInt 编码，负数位模式是预期结果
            result.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(),
                    remaining.intValue()));
        }
        for (Integer identifier : subscriptionIdentifiers) {
            result.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), identifier));
        }
        if (extras != null) {
            extras.listAll().forEach(result::add);
        }
        return result;
    }

    /**
     * 旧访问器适配：用户属性 Map（重复 key 后者覆盖）
     *
     * @return 用户属性 Map
     * @deprecated 有损：Map 会丢失重复 key 与顺序，仅用于旧 {@code MessageRegistry} 兼容；
     * 新路径应优先使用 {@link #getUserProperties()} 或 {@code PublishProperties} 本体。
     */
    @Deprecated
    public Map<String, String> userPropertiesAsMap() {
        Map<String, String> result = new LinkedHashMap<>();
        userProperties.forEach(pair -> result.put(pair.key(), pair.value()));
        return result;
    }

    /**
     * 旧访问器适配：用户属性 JSON
     *
     * @return 用户属性 JSON
     * @deprecated 有损：JSON 会丢失重复 key 与顺序，仅用于旧 {@code MessageRegistry} 兼容；
     * 新路径应优先使用 {@link #getUserProperties()} 或 {@code PublishProperties} 本体。
     */
    @Deprecated
    public String userPropertiesAsJson() {
        return JacksonUtil.map2Json(userPropertiesAsMap());
    }

    public Integer getPayloadFormat() {
        return payloadFormat;
    }

    public String getContentType() {
        return contentType;
    }

    public String getResponseTopic() {
        return responseTopic;
    }

    public byte[] getCorrelationData() {
        return correlationData == null ? null : Arrays.copyOf(correlationData, correlationData.length);
    }

    public List<UserPropertyPair> getUserProperties() {
        return userProperties;
    }

    @JsonProperty("expiryAtMillis")
    public Long expiryAtMillis() {
        return expiryAtMillis;
    }

    public List<Integer> getSubscriptionIdentifiers() {
        return subscriptionIdentifiers;
    }

    /**
     * 显式反序列化 {@link UserPropertyPair}
     * <p>
     * 项目使用的 Jackson 2.11 尚不支持 record 构造器推断，无法直接实例化 record；
     * 这里按序列化后的 {@code key}/{@code value} 字段还原，保持重复键与顺序不变。
     */
    static final class UserPropertyPairDeserializer extends JsonDeserializer<UserPropertyPair> {

        @Override
        public UserPropertyPair deserialize(JsonParser parser, DeserializationContext context)
                throws IOException {
            Map<?, ?> value = parser.readValueAs(Map.class);
            Object key = value.get("key");
            Object item = value.get("value");
            return new UserPropertyPair(key == null ? null : key.toString(),
                    item == null ? null : item.toString());
        }
    }
}
