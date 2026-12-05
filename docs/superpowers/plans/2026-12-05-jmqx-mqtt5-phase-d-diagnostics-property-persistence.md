# MQTT v5 Phase D：诊断与属性持久化 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 完成 MQTT v5 Phase D：PUBLISH 属性全链路持久化、Message Expiry、PUB*/UNSUBACK Reason Code、Reason String/User Property、Request/Response 基础能力。

**Architecture:** 新增 `PublishProperties` 值对象统一承载可持久化属性；`SessionMessage`/`RetainMessage`/QoS2 缓存/Will 共用该模型；过期时间以绝对 deadline 存储、投递时回填剩余秒数；控制包通过 `ReasonProperties` 按连接级 Problem Information 与配置构造诊断属性。

**Tech Stack:** Java 17、Netty 4.1.119 MQTT codec、Maven、JUnit 5、Reactor Netty 测试客户端。

---

## 文件结构

```text
jmqx-broker/src/main/java/plus/jmqx/broker/
  mqtt/message/
    UserPropertyPair.java       # 新增：User Property record
    PublishProperties.java      # 新增：可持久化 PUBLISH 属性值对象
    ReasonProperties.java       # 新增：控制包诊断属性构造
    SessionMessage.java         # 修改：组合 PublishProperties、过期返回 null
    RetainMessage.java          # 修改：组合 PublishProperties、过期返回 null
    MqttMessageBuilder.java     # 修改：ACK/UNSUBACK/DISCONNECT 属性重载
    MqttSession.java            # 修改：QoS2 缓存 entry、Will 过期字段
  mqtt/util/
    MessageExpiry.java          # 新增：过期计算
    MessageUtils.java           # 修改：过期感知的 wrapPublishMessage
  mqtt/channel/
    MqttConnection.java         # 修改：Request Problem/Response Information 标志
  mqtt/registry/impl/
    DefaultMessageRegistry.java # 修改：离线/保留消息过期清理
  mqtt/message/impl/
    PublishProcessor.java       # 修改：属性解析、过期、reason code、Response Topic 校验
    CommonProcessor.java        # 修改：PUBREL 合并投递与 PUBCOMP 0x92
    UnsubscribeProcessor.java   # 修改：UNSUBACK per-filter reason code
    ConnectProcessor.java       # 修改：连接级请求标志、CONNACK Response Information/诊断
  mqtt/session/
    DefaultSessionManager.java  # 修改：Will 属性与 retained Will/过期
  mqtt/MqttConfiguration.java   # 修改：responseInformation/reasonString 配置
```

---

## Task 1: `PublishProperties`、`UserPropertyPair` 与过期工具

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/UserPropertyPair.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/PublishProperties.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageExpiry.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/PublishPropertiesTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MessageExpiryTest.java`

- [x] **Step 1: 写失败测试 `MessageExpiryTest`**

```java
package plus.jmqx.broker.mqtt.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessageExpiryTest {

    @Test
    void absentIntervalNeverExpires() {
        assertNull(MessageExpiry.expiryAt(null, 1000L));
        assertNull(MessageExpiry.remainingSeconds(null, 5000L));
        assertFalse(MessageExpiry.expired(null, 5000L));
    }

    @Test
    void zeroIntervalExpiresImmediately() {
        Long expiryAt = MessageExpiry.expiryAt(0, 1000L);
        assertEquals(1000L, expiryAt);
        assertTrue(MessageExpiry.expired(expiryAt, 1000L));
        assertEquals(0L, MessageExpiry.remainingSeconds(expiryAt, 1000L));
    }

    @Test
    void remainingSecondsRoundsUpAndClampsToZero() {
        Long expiryAt = MessageExpiry.expiryAt(2, 1000L);
        assertEquals(2000L, MessageExpiry.remainingSeconds(expiryAt, 1001L));
        assertEquals(1L, MessageExpiry.remainingSeconds(expiryAt, 2500L));
        assertEquals(0L, MessageExpiry.remainingSeconds(expiryAt, 3000L));
        assertTrue(MessageExpiry.expired(expiryAt, 3000L));
    }

    @Test
    void unsignedIntervalIsSupported() {
        Long expiryAt = MessageExpiry.expiryAt(0xFFFF_FFFF, 0L);
        assertEquals(0xFFFF_FFFFL * 1000L, expiryAt);
    }
}
```

- [x] **Step 2: 写失败测试 `PublishPropertiesTest`**

```java
package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CORRELATION_DATA;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RESPONSE_TOPIC;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.USER_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PublishPropertiesTest {

    private static MqttPublishMessage message(MqttProperties properties) {
        return MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE, false, 1,
                "t/props", Unpooled.wrappedBuffer(new byte[]{1}), properties);
    }

    @Test
    void readsAllSupportedProperties() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(PAYLOAD_FORMAT_INDICATOR.value(), 1));
        properties.add(new MqttProperties.StringProperty(CONTENT_TYPE.value(), "application/json"));
        properties.add(new MqttProperties.StringProperty(RESPONSE_TOPIC.value(), "r/response"));
        properties.add(new MqttProperties.BinaryProperty(CORRELATION_DATA.value(), new byte[]{1, 2}));
        properties.add(new MqttProperties.UserProperty("k1", "v1"));
        properties.add(new MqttProperties.UserProperty("k1", "v2"));
        properties.add(new MqttProperties.IntegerProperty(PUBLICATION_EXPIRY_INTERVAL.value(), 10));
        MqttPublishMessage message = message(properties);
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 1000L);

            assertEquals(1, parsed.getPayloadFormat());
            assertEquals("application/json", parsed.getContentType());
            assertEquals("r/response", parsed.getResponseTopic());
            assertArrayEquals(new byte[]{1, 2}, parsed.getCorrelationData());
            assertEquals(List.of(new UserPropertyPair("k1", "v1"),
                    new UserPropertyPair("k1", "v2")), parsed.getUserProperties());
            assertEquals(11000L, parsed.expiryAtMillis());
            assertEquals(10L, parsed.remainingSeconds(1000L));
            assertFalse(parsed.expired(10999L));
            assertTrue(parsed.expired(11000L));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void ignoresTopicAliasButKeepsSubscriptionIdentifiers() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.TOPIC_ALIAS.value(), 3));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 7));
        MqttPublishMessage message = message(properties);
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 0L);
            assertEquals(List.of(7), parsed.getSubscriptionIdentifiers());
            MqttProperties delivery = parsed.toDeliveryProperties(0L, null);
            assertNull(delivery.getProperty(MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()));
            assertNull(delivery.getProperty(PUBLICATION_EXPIRY_INTERVAL.value()));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void deliveryPropertiesContainRemainingExpiryAndExtras() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(PUBLICATION_EXPIRY_INTERVAL.value(), 10));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        MqttPublishMessage message = message(properties);
        MqttProperties extras = new MqttProperties();
        extras.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 9));
        try {
            PublishProperties parsed = PublishProperties.fromPublish(message, 1000L);
            MqttProperties delivery = parsed.toDeliveryProperties(4500L, extras);

            assertEquals(7L, ((MqttProperties.IntegerProperty) delivery.getProperty(
                    PUBLICATION_EXPIRY_INTERVAL.value())).value().longValue());
            assertEquals("v", ((MqttProperties.UserProperty) delivery.getProperties(
                    USER_PROPERTY.value()).get(0)).value().value);
            assertEquals(9, ((MqttProperties.IntegerProperty) delivery.getProperty(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())).value().intValue());
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void fromWillUsesPublishTimeForExpiry() {
        MqttSession.Will will = MqttSession.Will.builder()
                .willTopic("w/t")
                .willMessage(new byte[]{1})
                .mqttQoS(MqttQoS.AT_LEAST_ONCE)
                .messageExpiryInterval(5)
                .payloadFormat((byte) 1)
                .contentType("text/plain")
                .responseTopic("r/t")
                .correlationData(new byte[]{3})
                .userProperties(java.util.Map.of("will", "yes"))
                .build();

        PublishProperties parsed = PublishProperties.fromWill(will, 2000L);

        assertEquals(7000L, parsed.expiryAtMillis());
        assertEquals(1, parsed.getPayloadFormat());
        assertEquals("text/plain", parsed.getContentType());
        assertEquals("r/t", parsed.getResponseTopic());
        assertArrayEquals(new byte[]{3}, parsed.getCorrelationData());
        assertEquals(List.of(new UserPropertyPair("will", "yes")), parsed.getUserProperties());
    }
}
```

- [x] **Step 3: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MessageExpiryTest,PublishPropertiesTest test`
Expected: 编译失败，`MessageExpiry`/`PublishProperties`/`UserPropertyPair` 不存在。

- [x] **Step 4: 新增 `UserPropertyPair`**

```java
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
```

- [x] **Step 5: 新增 `MessageExpiry`**

```java
package plus.jmqx.broker.mqtt.util;

/**
 * MQTT 5 Message Expiry 计算工具
 *
 * @author maxid
 * @since 2026/12/5
 */
public final class MessageExpiry {

    private MessageExpiry() {
    }

    /**
     * 将 Publication Expiry Interval（秒，无符号 32 位）转换为绝对过期时间
     *
     * @param intervalSeconds 间隔秒数；null 表示未设置
     * @param receivedAtMillis 接收时刻
     * @return 绝对过期时间；未设置返回 null
     */
    public static Long expiryAt(Integer intervalSeconds, long receivedAtMillis) {
        if (intervalSeconds == null) {
            return null;
        }
        return receivedAtMillis + Integer.toUnsignedLong(intervalSeconds) * 1000L;
    }

    /**
     * 计算剩余秒数（向上取整）
     *
     * @param expiryAtMillis 绝对过期时间；null 表示不过期
     * @param nowMillis       当前时刻
     * @return 剩余秒数；不过期返回 null，已过期返回 0
     */
    public static Long remainingSeconds(Long expiryAtMillis, long nowMillis) {
        if (expiryAtMillis == null) {
            return null;
        }
        long remainingMillis = expiryAtMillis - nowMillis;
        if (remainingMillis <= 0) {
            return 0L;
        }
        return (remainingMillis + 999L) / 1000L;
    }

    /**
     * 判断是否已过期
     *
     * @param expiryAtMillis 绝对过期时间；null 表示不过期
     * @param nowMillis       当前时刻
     * @return 是否过期
     */
    public static boolean expired(Long expiryAtMillis, long nowMillis) {
        return expiryAtMillis != null && expiryAtMillis <= nowMillis;
    }
}
```

- [x] **Step 6: 新增 `PublishProperties`**

```java
package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import plus.jmqx.broker.mqtt.util.MessageExpiry;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;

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
     */
    public PublishProperties(Integer payloadFormat, String contentType, String responseTopic,
                             byte[] correlationData, List<UserPropertyPair> userProperties,
                             Long expiryAtMillis, List<Integer> subscriptionIdentifiers) {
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
     * @param message         发布消息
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
     * @param will            遗愿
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
     * @param userPropertiesJson       用户属性 JSON
     * @param subscriptionIdentifiers  订阅标识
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
     *
     * @param nowMillis 当前时刻
     * @param extras    追加属性（如 Subscription Identifier），可空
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
                    MqttProperties.MqttPropertyType.CORRELATION_DATA.value(), correlationData));
        }
        for (UserPropertyPair pair : userProperties) {
            result.add(new MqttProperties.UserProperty(pair.key(), pair.value()));
        }
        Long remaining = MessageExpiry.remainingSeconds(expiryAtMillis, nowMillis);
        if (remaining != null) {
            result.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(),
                    remaining.intValue()));
        }
        if (extras != null) {
            extras.listAll().forEach(result::add);
        }
        return result;
    }

    /**
     * 旧访问器适配：用户属性 Map（重复 key 后者覆盖）
     */
    public Map<String, String> userPropertiesAsMap() {
        Map<String, String> result = new LinkedHashMap<>();
        userProperties.forEach(pair -> result.put(pair.key(), pair.value()));
        return result;
    }

    /**
     * 旧访问器适配：用户属性 JSON
     */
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

    public Long expiryAtMillis() {
        return expiryAtMillis;
    }

    public List<Integer> getSubscriptionIdentifiers() {
        return subscriptionIdentifiers;
    }
}
```

- [x] **Step 7: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=MessageExpiryTest,PublishPropertiesTest test`
Expected: 全部通过。

- [x] **Step 8: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/UserPropertyPair.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/PublishProperties.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageExpiry.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/PublishPropertiesTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MessageExpiryTest.java
git commit -m "feat(v5): 新增 PUBLISH 属性值对象与过期工具"
```

---

## Task 2: `SessionMessage` / `RetainMessage` 属性模型迁移

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SessionMessage.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/RetainMessage.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`（待发队列 null 处理）
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`（离线回放 null 处理）
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java`（保留消息 null 处理）
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/SessionMessageTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/RetainMessageTest.java`

- [x] **Step 1: 在 `SessionMessageTest` 增加失败测试**

```java
    @Test
    void roundTripsAllPublishPropertiesAndExpiry() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), 1));
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "application/json"));
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/t"));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.CORRELATION_DATA.value(), new byte[]{1, 2}));
        properties.add(new MqttProperties.UserProperty("k", "v1"));
        properties.add(new MqttProperties.UserProperty("k", "v2"));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 30));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 7));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 1, "s/t", Unpooled.wrappedBuffer(new byte[]{9}), properties);

        try {
            SessionMessage stored = SessionMessage.of("c1", source, System.currentTimeMillis());
            MqttSession session = MqttConnection.init(null, null).currentSession();
            session.setClientId("c1");
            session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
            MqttPublishMessage delivery = stored.toPublishMessage(session);
            try {
                MqttProperties delivered = delivery.variableHeader().properties();
                assertEquals(1, ((MqttProperties.IntegerProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value())).value().intValue());
                assertEquals("application/json", ((MqttProperties.StringProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.CONTENT_TYPE.value())).value());
                assertEquals("r/t", ((MqttProperties.StringProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value())).value());
                assertArrayEquals(new byte[]{1, 2}, ((MqttProperties.BinaryProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.CORRELATION_DATA.value())).value());
                assertEquals(2, delivered.getProperties(
                        MqttProperties.MqttPropertyType.USER_PROPERTY.value()).size());
                assertEquals(7, ((MqttProperties.IntegerProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())).value().intValue());
                long remaining = ((MqttProperties.IntegerProperty) delivered.getProperty(
                        MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value())).value().longValue();
                assertTrue(remaining > 0L && remaining <= 30L);
            } finally {
                MessageUtils.safeRelease(delivery);
            }
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void expiredMessageReturnsNull() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 1));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 1, "s/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        try {
            SessionMessage stored = SessionMessage.of("c1", source, 1000L);
            MqttSession session = MqttConnection.init(null, null).currentSession();
            session.setClientId("c1");
            session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
            assertNull(stored.toPublishMessage(session));
        } finally {
            MessageUtils.safeRelease(source);
        }
    }
```

（如果 `SessionMessageTest` 尚未导入 `assertNull`/`assertArrayEquals`/`assertTrue`/`MqttProperties`，一并补充。）

- [x] **Step 2: 在 `RetainMessageTest` 增加失败测试**

```java
    @Test
    void roundTripsAllPublishPropertiesAndExpires() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/t"));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.CORRELATION_DATA.value(), new byte[]{3}));
        properties.add(new MqttProperties.UserProperty("k", "v1"));
        properties.add(new MqttProperties.UserProperty("k", "v2"));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 30));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 7));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                true, 1, "r/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        try {
            RetainMessage retain = RetainMessage.of(source, System.currentTimeMillis());
            assertTrue(retain.getProperties().getSubscriptionIdentifiers().isEmpty());
            MqttSession session = MqttConnection.init(null, null).currentSession();
            session.setClientId("c1");
            session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
            MqttPublishMessage delivery = retain.toPublishMessage(session, 1);
            try {
                assertEquals(2, delivery.variableHeader().properties().getProperties(
                        MqttProperties.MqttPropertyType.USER_PROPERTY.value()).size());
                assertEquals("r/t", ((MqttProperties.StringProperty) delivery.variableHeader()
                        .properties().getProperty(MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value())).value());
                assertTrue(delivery.variableHeader().properties().getProperties(
                        MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()).isEmpty());
            } finally {
                MessageUtils.safeRelease(delivery);
            }
            RetainMessage expired = RetainMessage.of(source, 0L);
            assertNull(expired.toPublishMessage(session, 1));
        } finally {
            MessageUtils.safeRelease(source);
        }
    }
```

- [x] **Step 3: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=SessionMessageTest,RetainMessageTest test`
Expected: 编译失败或断言失败（尚无 `properties` 字段/新重载）。

- [x] **Step 4: 修改 `SessionMessage`**

新增字段：

```java
    /**
     * 可持久化 PUBLISH 属性
     * <p>
     * 标记 {@code @JsonIgnore}：外部 MessageRegistry 仍按旧字段序列化，避免新增字段破坏反序列化。
     */
    @JsonIgnore
    private PublishProperties properties;
```

新增构造重载并替换旧 `of` 的方法体：

```java
    public static SessionMessage of(String clientId, MqttPublishMessage message) {
        return of(clientId, message, System.currentTimeMillis());
    }

    public static SessionMessage of(String clientId, MqttPublishMessage message, long receivedAtMillis) {
        return of(clientId, message, PublishProperties.fromPublish(message, receivedAtMillis));
    }

    /**
     * 使用已解析属性构建会话消息
     *
     * @param clientId   客户端 ID
     * @param message    发布消息
     * @param properties 属性（调用方负责过期时间语义）
     * @return 会话消息
     */
    @SuppressWarnings("deprecation")
    public static SessionMessage of(String clientId, MqttPublishMessage message,
                                    PublishProperties properties) {
        MqttPublishVariableHeader header = message.variableHeader();
        return SessionMessage.builder()
                .clientId(clientId)
                .topic(header.topicName())
                .qos(message.fixedHeader().qosLevel().value())
                .retain(message.fixedHeader().isRetain())
                .body(MessageUtils.copyByteBuf(message.payload()))
                .properties(properties)
                .userProperties(properties.userPropertiesAsJson())
                .subscriptionIdentifiers(properties.getSubscriptionIdentifiers())
                .build();
    }
```

替换 `toPublishMessage`：

```java
    public MqttPublishMessage toPublishMessage(MqttSession session) {
        long now = System.currentTimeMillis();
        PublishProperties effective = properties != null
                ? properties
                : PublishProperties.ofLegacy(userProperties, subscriptionIdentifiers);
        if (effective.expired(now)) {
            log.debug("offline message expired for [{}], topic={}", session.getClientId(), topic);
            return null;
        }
        int packetId = qos > 0 ? session.generateMessageId() : 0;
        MqttQoS deliveryQos = MqttQoS.valueOf(this.qos);
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], degrade offline msg to QoS0", session.getClientId());
            packetId = 0;
            deliveryQos = MqttQoS.AT_MOST_ONCE;
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            MqttProperties deliveryProperties = effective.toDeliveryProperties(now, null);
            return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body), deliveryProperties);
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }
```

删除原方法体内的旧属性拼装代码；保留 `userProperties`/`subscriptionIdentifiers` 字段与 Javadoc，标记为“仅旧构造路径/自定义持久化兼容”。补充 import `com.fasterxml.jackson.annotation.JsonIgnore`。

- [x] **Step 5: 修改 `RetainMessage`**

新增字段：

```java
    /**
     * 可持久化 PUBLISH 属性
     * <p>
     * 标记 {@code @JsonIgnore}：外部 MessageRegistry 仍按旧字段序列化，避免新增字段破坏反序列化。
     */
    @JsonIgnore
    private PublishProperties properties;
```

补充 import `com.fasterxml.jackson.annotation.JsonIgnore`。

替换 `of` 与 `toPublishMessage`：

```java
    public static RetainMessage of(MqttPublishMessage message) {
        return of(message, System.currentTimeMillis());
    }

    public static RetainMessage of(MqttPublishMessage message, long receivedAtMillis) {
        return of(message, PublishProperties.fromPublish(message, receivedAtMillis));
    }

    @SuppressWarnings("deprecation")
    public static RetainMessage of(MqttPublishMessage message, PublishProperties properties) {
        MqttPublishVariableHeader header = message.variableHeader();
        // 保留消息是主题级数据，不携带发布者侧的 Subscription Identifier
        PublishProperties retained = properties.withSubscriptionIdentifiers(List.of());
        return RetainMessage.builder()
                .topic(header.topicName())
                .qos(message.fixedHeader().qosLevel().value())
                .retain(message.fixedHeader().isRetain())
                .body(MessageUtils.copyByteBuf(message.payload()))
                .properties(retained)
                .userProperties(retained.userPropertiesAsJson())
                .build();
    }

    public MqttPublishMessage toPublishMessage(MqttSession session, int topicQos,
                                               MqttProperties extraProperties) {
        long now = System.currentTimeMillis();
        PublishProperties effective = properties != null
                ? properties
                : PublishProperties.ofLegacy(userProperties, null);
        if (effective.expired(now)) {
            log.debug("retained message expired for [{}], topic={}", session.getClientId(), topic);
            return null;
        }
        MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(topicQos, this.qos));
        int packetId = deliveryQos.value() > 0 ? session.generateMessageId() : 0;
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], degrade retain msg to QoS0", session.getClientId());
            packetId = 0;
            deliveryQos = MqttQoS.AT_MOST_ONCE;
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            return MqttMessageBuilder.publishMessage(false, deliveryQos, true, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body),
                    effective.toDeliveryProperties(now, extraProperties));
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, true, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }
```

- [x] **Step 5b: 处理 `toPublishMessage` 返回 null 的调用点**

`SessionMessage.toPublishMessage` 与 `RetainMessage.toPublishMessage` 现在可能返回 null，以下三个生产调用点必须判空：

`MqttSession.drainOutboundLocked`：

```java
            MqttPublishMessage message = next.toPublishMessage(this);
            if (message == null) {
                outboundPending.pollFirst();
                MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                continue;
            }
```

`ConnectProcessor.sendOfflineMessage`：

```java
            SessionMessage message = messages.get(index);
            MqttPublishMessage publish = message.toPublishMessage(session);
            if (publish == null) {
                MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                continue;
            }
            PublishResult result = session.sendPublish(publish, connection);
```

`SubscribeProcessor` 保留消息下发：

```java
                MqttPublishMessage publish = delivery.message().toPublishMessage(
                        session, delivery.qos().value(), extras);
                if (publish == null) {
                    MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                    continue;
                }
                session.write(publish, delivery.qos().value() > 0);
```

- [x] **Step 6: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=SessionMessageTest,RetainMessageTest test`
Expected: 全部通过。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SessionMessage.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/RetainMessage.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/SessionMessageTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/RetainMessageTest.java
git commit -m "feat(v5): 会话与保留消息承载完整 PUBLISH 属性"
```

---

## Task 3: QoS2 缓存 entry 与 Will 属性模型

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`（临时 null 安全，Task 5 再整体替换）
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java:370-385`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttSessionQos2CacheTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttSessionFlowControlTest.java`（反射占位 Map 类型修正）
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java`（parseWill 缺省/0 解析）
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/PublishPropertiesTest.java`（Will 缺省/显式 0 区分）

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttSessionQos2CacheTest {

    @Test
    void storesExpiryDeadlineWithCachedMessage() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                false, 7, "q2/t", Unpooled.wrappedBuffer(new byte[]{1}));

        assertTrue(session.cacheQos2Msg(7, message, 5000L));
        assertTrue(session.existQos2Msg(7));
        MqttSession.Qos2CacheEntry entry = session.removeQos2CacheEntry(7);
        assertSame(message, entry.message());
        assertEquals(5000L, entry.expiryAtMillis().longValue());
        assertFalse(session.existQos2Msg(7));
        assertNull(session.removeQos2Msg(7));
        message.release();
    }

    @Test
    void legacyCacheMethodUsesNoExpiry() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                false, 8, "q2/t", Unpooled.wrappedBuffer(new byte[]{1}));

        assertTrue(session.cacheQos2Msg(8, message));
        assertNull(session.removeQos2CacheEntry(8).expiryAtMillis());
        message.release();
    }
}
```

在 `PublishPropertiesTest` 增加（验证 Will 过期“缺省”与“显式 0”可区分，修复 Task 1 审查发现的缺陷）：

```java
    @Test
    void willExpiryDistinguishesAbsentFromZero() {
        MqttSession.Will absent = MqttSession.Will.builder()
                .willTopic("w/t")
                .build();
        assertNull(PublishProperties.fromWill(absent, 1000L).expiryAtMillis());

        MqttSession.Will zero = MqttSession.Will.builder()
                .willTopic("w/t")
                .messageExpiryInterval(0)
                .build();
        assertEquals(1000L, PublishProperties.fromWill(zero, 1000L).expiryAtMillis());
    }
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttSessionQos2CacheTest,PublishPropertiesTest test`
Expected: 编译失败/断言失败，`cacheQos2Msg(int, MqttPublishMessage, Long)`/`Qos2CacheEntry` 不存在，且 Will 缺省过期被误判为 1000。

- [x] **Step 3: 修改 `MqttSession`**

字段改为：

```java
    @JsonIgnore
    private transient volatile Map<Integer, Qos2CacheEntry> qos2MsgCache;
```

新增嵌套 record 与方法：

```java
    /**
     * QoS2 缓存条目
     *
     * @param message        发布消息
     * @param expiryAtMillis 绝对过期时间；null=不过期
     */
    public record Qos2CacheEntry(MqttPublishMessage message, Long expiryAtMillis) {
    }

    public boolean cacheQos2Msg(int messageId, MqttPublishMessage publishMessage) {
        return cacheQos2Msg(messageId, publishMessage, null);
    }

    public boolean cacheQos2Msg(int messageId, MqttPublishMessage publishMessage, Long expiryAtMillis) {
        if (maxInflightQos2 > 0 && qos2MsgCache.size() >= maxInflightQos2) {
            log.warn("QoS2 inflight limit reached for [{}], max={}, dropping msgId={}",
                    clientId, maxInflightQos2, messageId);
            MessageUtils.safeRelease(publishMessage);
            return false;
        }
        qos2MsgCache.put(messageId, new Qos2CacheEntry(publishMessage, expiryAtMillis));
        return true;
    }

    public MqttPublishMessage removeQos2Msg(int messageId) {
        Qos2CacheEntry entry = qos2MsgCache.remove(messageId);
        return entry == null ? null : entry.message();
    }

    public Qos2CacheEntry removeQos2CacheEntry(int messageId) {
        return qos2MsgCache.remove(messageId);
    }
```

`clearTransientState`：

```java
        if (this.qos2MsgCache != null) {
            this.qos2MsgCache.values().forEach(entry -> MessageUtils.safeRelease(entry.message()));
            this.qos2MsgCache.clear();
        }
```

`MqttSession.init` 中的 `session.setQos2MsgCache(new ConcurrentHashMap<>());` 保持不变（泛型推断）。

- [x] **Step 4: 修改 `MqttSession.Will`**

将 `private int messageExpiryInterval;` 改为 `private Integer messageExpiryInterval;`，并新增：

```java
        /**
         * 转换为可持久化属性（过期从实际发布时刻起算）
         *
         * @param publishedAtMillis 发布时刻
         * @return 属性对象
         */
        public PublishProperties toPublishProperties(long publishedAtMillis) {
            return PublishProperties.fromWill(this, publishedAtMillis);
        }
```

补充 import：

```java
import plus.jmqx.broker.mqtt.message.PublishProperties;
```

`ConnectProcessor.parseWill` 目前用的是带默认值的 `getInt(properties, type, 0)`（返回 `int`），会把“未设置”与“显式 0”都变成 0。改为可空重载，保留缺省语义：

```java
                .messageExpiryInterval(MqttPropertiesUtils.getInt(properties,
                        MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL))
```

- [x] **Step 4b: `DefaultSessionManager.willProperties` 临时 null 安全**

`Will.messageExpiryInterval` 由 `int` 改为 `Integer` 后，原 `!= 0` 会 NPE。将 `DefaultSessionManager.willProperties` 中的判断改为：

```java
        if (will.getMessageExpiryInterval() != null) {
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(),
                    will.getMessageExpiryInterval()));
        }
```

说明：显式 0 现在会写入属性（立即过期语义），缺省 null 不写。Task 5 会用 `PublishProperties.fromWill` 整体替换该方法。

- [x] **Step 5: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=MqttSessionQos2CacheTest,PublishPropertiesTest test`
Expected: 通过。

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttSessionQos2CacheTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/PublishPropertiesTest.java
git commit -m "feat(v5): QoS2 缓存记录过期时间与 Will 属性模型"
```

- [x] **Step 9: 质量审查修复**

1. `MqttSessionFlowControlTest` 的反射注入 Map 改为 `Map<Integer, MqttSession.Qos2CacheEntry>` 的只读 `AbstractMap`（`containsKey` 恒 true、`entrySet` 为空、`size=65535`），不再向缓存放入 null 值。
2. `MqttSessionQos2CacheTest` 增加 `closeReleasesCachedMessages`：带 expiry 与不带 expiry 各缓存一条，`session.close()` 后 `refCnt()==0` 且 `existQos2Msg` 为 false。
3. `MqttSession` 三参数 `cacheQos2Msg` 补 Javadoc：返回 false 时已释放入参，调用方不得再次释放；两参数重载说明委托语义。
4. `ConnectProcessorTest` 增加 `parseWillDistinguishesAbsentAndZeroExpiry`：反射调用 `parseWill`，断言缺省 → null、显式 0 → 0、显式 5 → 5。

运行：`mvn -pl jmqx-broker -Dtest=MqttSessionQos2CacheTest,PublishPropertiesTest,DefaultSessionManagerTest,ConnectProcessorTest,MqttSessionFlowControlTest test`

提交：`test(v5): 加固 QoS2 缓存释放与 Will 过期解析测试`（4 文件：`MqttSession`、`MqttSessionQos2CacheTest`、`MqttSessionFlowControlTest`、`ConnectProcessorTest`）。

---

## Task 4: 过期感知的 `MessageUtils` 与 PUBLISH 在线/离线/保留接入

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageUtils.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MessageUtilsTest.java`（新建）

- [x] **Step 1: 新建 `MessageUtilsTest` 并写失败测试**

```java
package plus.jmqx.broker.mqtt.util;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class MessageUtilsTest {

    @Test
    void rewritesExpiryToRemainingSecondsAndStripsAliasAndSourceIdentifier() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 10));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.TOPIC_ALIAS.value(), 3));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 9));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 1, "m/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        MqttProperties extras = new MqttProperties();
        extras.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 7));

        MqttPublishMessage wrapped = MessageUtils.wrapPublishMessage(source, MqttQoS.AT_LEAST_ONCE,
                2, MqttVersion.MQTT_5.protocolLevel(), false, extras, 11000L, 4500L);
        try {
            MqttProperties result = wrapped.variableHeader().properties();
            assertEquals(7L, ((MqttProperties.IntegerProperty) result.getProperty(
                    MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value())).value().longValue());
            assertNull(result.getProperty(MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()));
            assertEquals(1, result.getProperties(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()).size());
            assertEquals(7, ((MqttProperties.IntegerProperty) result.getProperty(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())).value().intValue());
            assertEquals("v", ((MqttProperties.UserProperty) result.getProperties(
                    MqttProperties.MqttPropertyType.USER_PROPERTY.value()).get(0)).value().value);
        } finally {
            MessageUtils.safeRelease(wrapped);
            MessageUtils.safeRelease(source);
        }
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MessageUtilsTest test`
Expected: 编译失败，8 参数重载不存在。

- [x] **Step 3: 修改 `MessageUtils`**

新增 8 参数重载，并将现有 6 参数重载改为委托：

```java
    public static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                        int messageId, byte protocolVersion,
                                                        boolean retain, MqttProperties extraProperties) {
        return wrapPublishMessage(message, mqttQoS, messageId, protocolVersion, retain,
                extraProperties, false, null, 0L);
    }

    /**
     * 按目标协议版本包装发布消息，并按绝对过期时间回填剩余 Publication Expiry Interval
     *
     * @param message         源发布消息
     * @param mqttQoS         下发 QoS
     * @param messageId       消息 ID
     * @param protocolVersion 目标协议版本
     * @param retain          下发 retain 标志
     * @param extraProperties 附加属性
     * @param expiryAtMillis  绝对过期时间；null=不带过期属性
     * @param nowMillis       当前时刻
     * @return 发布消息
     */
    public static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                        int messageId, byte protocolVersion,
                                                        boolean retain, MqttProperties extraProperties,
                                                        Long expiryAtMillis, long nowMillis) {
        return wrapPublishMessage(message, mqttQoS, messageId, protocolVersion, retain,
                extraProperties, true, expiryAtMillis, nowMillis);
    }

    private static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                         int messageId, byte protocolVersion,
                                                         boolean retain, MqttProperties extraProperties,
                                                         boolean rewriteExpiry, Long expiryAtMillis,
                                                         long nowMillis) {
        MqttPublishVariableHeader srcVariableHeader = message.variableHeader();
        MqttFixedHeader srcFixedHeader = message.fixedHeader();
        MqttFixedHeader fixedHeader = new MqttFixedHeader(srcFixedHeader.messageType(), false,
                mqttQoS, retain, srcFixedHeader.remainingLength());
        MqttProperties properties = MqttProperties.NO_PROPERTIES;
        if (MqttVersion.MQTT_5.protocolLevel() == protocolVersion) {
            properties = new MqttProperties();
            if (srcVariableHeader.properties() != null) {
                for (MqttProperties.MqttProperty<?> property : srcVariableHeader.properties().listAll()) {
                    int propertyId = property.propertyId();
                    if (propertyId == MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()
                            || propertyId == MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()
                            || (rewriteExpiry && propertyId
                            == MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value())) {
                        continue;
                    }
                    properties.add(property);
                }
            }
            if (rewriteExpiry && expiryAtMillis != null) {
                Long remaining = MessageExpiry.remainingSeconds(expiryAtMillis, nowMillis);
                if (remaining != null) {
                    properties.add(new MqttProperties.IntegerProperty(
                            MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(),
                            remaining.intValue()));
                }
            }
            if (extraProperties != null) {
                extraProperties.listAll().forEach(properties::add);
            }
        }
        MqttPublishVariableHeader variableHeader =
                new MqttPublishVariableHeader(srcVariableHeader.topicName(), messageId, properties);
        return new MqttPublishMessage(fixedHeader, variableHeader, message.payload().copy());
    }
```

补充 import `MessageExpiry`。

- [x] **Step 4: 修改 `PublishProcessor`**

在 `processAuthorized` 开头解析属性：

```java
        long receivedAt = wrapper.getTimestamp() > 0 ? wrapper.getTimestamp() : System.currentTimeMillis();
        PublishProperties publishProperties = PublishProperties.fromPublish(message, receivedAt);
        Long expiryAtMillis = publishProperties.expiryAtMillis();
```

把 `RetainMessage.of(message)` 改为：

```java
            messageRegistry.saveRetainMessage(RetainMessage.of(message, publishProperties));
```

把 `send(...)` 的三处调用改为传入 `publishProperties` 与 `expiryAtMillis`：

```java
send(topics, ..., message, messageRegistry, publishProperties, expiryAtMillis);
```

`send` 方法签名与实现改为：

```java
    private void send(Set<SubscribeTopic> subscribeTopics, String publisherClientId,
                      MqttPublishMessage message, MessageRegistry messageRegistry,
                      PublishProperties publishProperties, Long expiryAtMillis) {
        if (subscribeTopics.isEmpty()) {
            return;
        }
        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                subscribeTopics, publisherClientId, message.fixedHeader().qosLevel(),
                message.fixedHeader().isRetain());
        long now = System.currentTimeMillis();
        for (SubscriptionDelivery.Delivery delivery : deliveries) {
            MqttSession target = delivery.session();
            SessionStatus status = target.getStatus();
            if (status == SessionStatus.DESTROYED) {
                continue;
            }
            if (status != SessionStatus.ONLINE) {
                PublishProperties targetProperties = publishProperties.withSubscriptionIdentifiers(
                        new ArrayList<>(delivery.identifiers()));
                MqttPublishMessage offline = MessageUtils.wrapPublishMessage(message, delivery.qos(), 0,
                        target.getProtocolVersion(), delivery.retain(), delivery.extraProperties(),
                        expiryAtMillis, now);
                try {
                    messageRegistry.saveSessionMessage(
                            SessionMessage.of(target.getClientId(), offline, targetProperties));
                } finally {
                    MessageUtils.safeRelease(offline);
                }
                continue;
            }
            int packetId = delivery.packetId();
            if (delivery.qos().value() > 0 && packetId <= 0) {
                packetId = target.generateMessageId();
                if (packetId < 0) {
                    continue;
                }
            }
            MqttPublishMessage publish = MessageUtils.wrapPublishMessage(message, delivery.qos(),
                    packetId, target.getProtocolVersion(), delivery.retain(),
                    delivery.extraProperties(), expiryAtMillis, now);
            target.write(publish, delivery.qos().value() > 0);
        }
    }
```

定向投递的 `send(String clientId, ...)` 也要加参数并透传：

```java
    private void send(String clientId, String publisherClientId, MqttPublishMessage message,
                      ReceiveContext<?> context, PublishProperties publishProperties,
                      Long expiryAtMillis) {
        ...
        send(matches, publisherClientId, message, context.getMessageRegistry(),
                publishProperties, expiryAtMillis);
    }
```

`processAuthorized` 的定向投递调用同步修改。

QoS2 缓存路径：

```java
                if (!session.cacheQos2Msg(header.packetId(), MessageUtils.wrapPublishMessage(
                        message, qos, 0, session.getProtocolVersion(),
                        message.fixedHeader().isRetain(), null),
                        expiryAtMillis)) {
```

补充 import `PublishProperties`、`java.util.ArrayList`（已存在则跳过）。

- [x] **Step 5: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=MessageUtilsTest,PublishProcessorTest test`
Expected: 通过。

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageUtils.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MessageUtilsTest.java
git commit -m "feat(v5): PUBLISH 在线与离线投递接入完整属性与过期"
```

---

## Task 5: 注册中心过期清理、PUBREL 与 Will

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/impl/DefaultMessageRegistry.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/registry/DefaultMessageRegistryTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`

- [x] **Step 1: 写失败的注册中心测试**

```java
package plus.jmqx.broker.mqtt.registry;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultMessageRegistryTest {

    @Test
    void dropsExpiredOfflineMessagesOnRead() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 1, "o/t", Unpooled.wrappedBuffer(new byte[]{1}));
        try {
            SessionMessage stored = SessionMessage.of("c1", source, System.currentTimeMillis());
            registry.saveSessionMessage(stored);
            // 入队后再改为已过期，验证读取侧过滤而非入队侧丢弃
            stored.setProperties(stored.getProperties().withExpiryAt(1L));
            assertTrue(registry.getSessionMessage("c1").isEmpty());
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void dropsExpiredRetainedMessagesOnRead() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 1));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                true, 1, "r/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        try {
            RetainMessage stored = RetainMessage.of(source, System.currentTimeMillis());
            registry.saveRetainMessage(stored);
            // 存入后再改为已过期，验证读取侧惰性清理而非入队侧过滤
            stored.setProperties(stored.getProperties().withExpiryAt(1L));
            List<RetainMessage> result = registry.getRetainMessage("r/t");
            assertEquals(0, result.size());
        } finally {
            MessageUtils.safeRelease(source);
        }
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=DefaultMessageRegistryTest test`
Expected: 失败（过期项仍返回）。

- [x] **Step 3: 修改 `DefaultMessageRegistry`**

`saveSessionMessage` 开头增加：

```java
        if (sessionMessage.getProperties() != null
                && sessionMessage.getProperties().expired(System.currentTimeMillis())) {
            log.debug("drop expired offline message for [{}]", sessionMessage.getClientId());
            return;
        }
```

`getSessionMessage` 改为过滤并正确扣减计数：

```java
    @Override
    public List<SessionMessage> getSessionMessage(String clientIdentifier) {
        Queue<SessionMessage> queue = sessionMessages.remove(clientIdentifier);
        if (queue == null || queue.isEmpty()) {
            return Collections.emptyList();
        }
        long now = System.currentTimeMillis();
        List<SessionMessage> messages = new ArrayList<>(queue.size());
        int dequeued = 0;
        SessionMessage message;
        while ((message = queue.poll()) != null) {
            dequeued++;
            if (message.getProperties() != null && message.getProperties().expired(now)) {
                MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                continue;
            }
            messages.add(message);
        }
        if (maxTotalOfflineMessages > 0) {
            totalOfflineCounter.addAndGet(-dequeued);
        }
        return messages;
    }
```

`saveRetainMessage` 开头：

```java
        if (retainMessage.getProperties() != null
                && retainMessage.getProperties().expired(System.currentTimeMillis())) {
            retainMessages.remove(retainMessage.getTopic());
            return;
        }
```

`getRetainMessage` 改为惰性清理：

```java
    @Override
    public List<RetainMessage> getRetainMessage(String topic) {
        if (retainMessages.isEmpty()) {
            return Collections.emptyList();
        }
        long now = System.currentTimeMillis();
        if (!topic.contains("+") && !topic.contains("#")) {
            RetainMessage retainMessage = retainMessages.get(topic);
            if (retainMessage == null) {
                return Collections.emptyList();
            }
            if (retainMessage.getProperties() != null && retainMessage.getProperties().expired(now)) {
                retainMessages.remove(topic, retainMessage);
                MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                return Collections.emptyList();
            }
            return Collections.singletonList(retainMessage);
        }
        Pattern pattern = retainPattern(topic);
        List<RetainMessage> result = new ArrayList<>();
        for (Map.Entry<String, RetainMessage> entry : retainMessages.entrySet()) {
            if (!pattern.matcher(entry.getKey()).matches()) {
                continue;
            }
            RetainMessage retainMessage = entry.getValue();
            if (retainMessage.getProperties() != null && retainMessage.getProperties().expired(now)) {
                retainMessages.remove(entry.getKey(), retainMessage);
                MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                continue;
            }
            result.add(retainMessage);
        }
        return result;
    }
```

补充 import `MetricsManagerHolder`。

- [x] **Step 4: 修改 `CommonProcessor` PUBREL**

将 `MqttPublishMessage pmsg = session.removeQos2Msg(header2.messageId());` 改为：

```java
                MqttSession.Qos2CacheEntry cacheEntry = session.removeQos2CacheEntry(header2.messageId());
                MqttPublishMessage pmsg = cacheEntry == null ? null : cacheEntry.message();
                Long cachedExpiryAt = cacheEntry == null ? null : cacheEntry.expiryAtMillis();
```

`cached` 逻辑保持不变；扇出前解析属性，并在已过期时跳过扇出（仍回 PUBCOMP、仍释放入站配额）：

```java
                        long now = System.currentTimeMillis();
                        PublishProperties publishProperties = PublishProperties.fromPublish(pmsg, now)
                                .withExpiryAt(cachedExpiryAt);
                        Long expiryAtMillis = publishProperties.expiryAtMillis();
                        if (publishProperties.expired(now)) {
                            MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                        } else {
                            // 原有 deliveries 循环整体放入此分支
                        }
```

离线分支：

```java
                                MqttPublishMessage offline = MessageUtils.wrapPublishMessage(pmsg,
                                        delivery.qos(), 0, target.getProtocolVersion(), delivery.retain(),
                                        delivery.extraProperties(), expiryAtMillis, now);
                                try {
                                    messageRegistry.saveSessionMessage(SessionMessage.of(
                                            target.getClientId(), offline,
                                            publishProperties.withSubscriptionIdentifiers(
                                                    new ArrayList<>(delivery.identifiers()))));
                                } finally {
                                    MessageUtils.safeRelease(offline);
                                }
```

在线分支：

```java
                            target.write(MessageUtils.wrapPublishMessage(pmsg, delivery.qos(), packetId,
                                    target.getProtocolVersion(), delivery.retain(),
                                    delivery.extraProperties(), expiryAtMillis, now),
                                    delivery.qos().value() > 0);
```

补充 import `PublishProperties`、`java.util.ArrayList`、`MetricsManagerHolder`。

- [x] **Step 5: 修改 `DefaultSessionManager.publishWill`**

替换 `publishWill` 与 `willProperties`：

```java
    private void publishWill(MqttSession session) {
        MqttSession.Will will = session.getWill();
        if (will == null || will.getWillTopic() == null) {
            return;
        }
        MqttQoS willQoS = will.getMqttQoS() == null ? MqttQoS.AT_MOST_ONCE : will.getMqttQoS();
        long publishedAt = System.currentTimeMillis();
        PublishProperties willProperties = PublishProperties.fromWill(will, publishedAt);
        byte[] payload = will.getWillMessage() == null ? new byte[0] : will.getWillMessage();
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, willQoS, will.isRetain(),
                0, will.getWillTopic(), Unpooled.wrappedBuffer(payload),
                willProperties.toDeliveryProperties(publishedAt, null));
        try {
            if (messageRegistry != null && will.isRetain() && !willProperties.expired(publishedAt)) {
                messageRegistry.saveRetainMessage(RetainMessage.of(source, willProperties));
            }
            Set<SubscribeTopic> targets = topicRegistry.getSubscribesByTopic(
                    will.getWillTopic(), willQoS);
            if (targets.isEmpty()) {
                log.debug("no subscribers for will topic [{}], skip fan-out", will.getWillTopic());
                return;
            }
            List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                    targets, session.getClientId(), willQoS, will.isRetain());
            for (SubscriptionDelivery.Delivery delivery : deliveries) {
                MqttSession subscriber = delivery.session();
                SessionStatus status = subscriber.getStatus();
                if (status != SessionStatus.ONLINE) {
                    continue;
                }
                int packetId = delivery.packetId();
                if (delivery.qos().value() > 0 && packetId <= 0) {
                    packetId = subscriber.generateMessageId();
                    if (packetId < 0) {
                        continue;
                    }
                }
                MqttPublishMessage message = MessageUtils.wrapPublishMessage(source, delivery.qos(),
                        packetId, subscriber.getProtocolVersion(), delivery.retain(),
                        delivery.extraProperties(), willProperties.expiryAtMillis(), publishedAt);
                subscriber.write(message, delivery.qos().value() > 0);
            }
        } finally {
            MessageUtils.safeRelease(source);
        }
        MetricsManagerHolder.get().recordWillPublished();
    }
```

删除 `willProperties(MqttSession.Will)` 私有方法及不再使用的 import（`MqttProperties` 仍被其他方法使用则保留）。

- [x] **Step 6: 修改 `ClusterReceiver.getMqttMessage` 时间戳**

```java
                message.getTimestamp() > 0 ? message.getTimestamp() : System.currentTimeMillis(),
```

替换原来的 `System.currentTimeMillis()`。

- [x] **Step 7: 增加 Will 测试**

在 `DefaultSessionManagerTest` 新增：

```java
    @Test
    void publishesRetainedWillWithFullProperties() {
        MqttConfiguration config = config();
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c-will-props", false, 1)).session();
            old.setWill(MqttSession.Will.builder()
                    .willTopic("w/props")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_LEAST_ONCE)
                    .isRetain(true)
                    .messageExpiryInterval(30)
                    .contentType("text/plain")
                    .responseTopic("r/will")
                    .correlationData(new byte[]{4})
                    .userProperties(Map.of("k", "v"))
                    .build());
            old.setStatus(SessionStatus.ONLINE);
            manager.detach(first);
            old.setExpireAt(System.currentTimeMillis() - 1);

            manager.connect(MqttConnection.init(null, null), request("c-will-props", false, 30));

            List<RetainMessage> retained = messages.getRetainMessage("w/props");
            assertEquals(1, retained.size());
            RetainMessage message = retained.get(0);
            long remaining = message.getProperties().remainingSeconds(System.currentTimeMillis());
            assertTrue(remaining >= 29L && remaining <= 30L);
            assertEquals("text/plain", message.getProperties().getContentType());
            assertEquals("r/will", message.getProperties().getResponseTopic());
        } finally {
            manager.shutdown();
        }
    }
```

（如 `DefaultSessionManagerTest` 未导入 `Map`/`RetainMessage`/`DefaultMessageRegistry`，补充。）

- [x] **Step 8: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=DefaultMessageRegistryTest,DefaultSessionManagerTest,CommonProcessorTest test`
Expected: 通过；若 `CommonProcessorTest` 不存在则忽略该测试名。

- [x] **Step 9: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/impl/DefaultMessageRegistry.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/registry/DefaultMessageRegistryTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java
git commit -m "feat(v5): 过期清理、PUBREL 与 Will 接入属性模型"
```

- [x] **Step 10: 质量审查修复**

1. `saveRetainMessage` 容量满时先 `sweepExpiredRetained(now)`，再复查容量；清理项记录 `message_expired`。
2. `saveSessionMessage`/`saveRetainMessage` 入队/落库侧过期丢弃也记录 `message_expired`。
3. `CommonProcessor` 在 `cachedExpiryAt == null` 时保留 `fromPublish` 解析出的 expiry，避免双参缓存路径丢失过期时间。
4. `DefaultSessionManager.publishWill`：删除未使用 `Map` import；`expired` 时跳过在线扇出并记 `message_expired`；`recordWillPublished()` 移入 `finally` 且仅在 `!expired` 时记录（无订阅者的 retained Will 也计数）。
5. `DefaultSessionManagerTest` 增加 payloadFormat/correlationData/userProperty 断言，放宽剩余时间断言。
6. `DefaultMessageRegistryTest` 增加通配符读取清理用例。
7. PUBREL 过期路径的端到端覆盖放到 Task 12 网络用例（本阶段无 CommonProcessor 测试基建）。

提交：`fix(v5): 加固保留消息回收与过期 Will 语义`（Task 5 实际变更的 5 个文件，ClusterReceiver 未改动）。

---

## Task 6: 配置、连接级标志与 `ReasonProperties`

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/ReasonProperties.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/ReasonPropertiesTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;

import java.util.Map;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REASON_STRING;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.USER_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReasonPropertiesTest {

    private static MqttConfiguration config() {
        MqttConfiguration config = new MqttConfiguration();
        config.setReasonStringEnabled(true);
        config.setReasonStrings(Map.of(0x87, "denied by policy"));
        config.setServerUserProperties(Map.of("server", "jmqx"));
        return config;
    }

    @Test
    void buildsReasonStringAndUserPropertiesForErrors() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttProperties properties = ReasonProperties.build(connection, MqttVersion.MQTT_5.protocolLevel(),
                0x87, config());

        assertEquals("denied by policy", ((MqttProperties.StringProperty) properties.getProperty(
                REASON_STRING.value())).value());
        assertEquals("jmqx", ((MqttProperties.UserProperty) properties.getProperties(
                USER_PROPERTY.value()).get(0)).value().value);
    }

    @Test
    void suppressesProblemInformationWhenClientRequestsZero() {
        MqttConnection connection = MqttConnection.init(null, null);
        connection.setRequestProblemInformation(false);

        assertTrue(ReasonProperties.build(connection, MqttVersion.MQTT_5.protocolLevel(),
                0x87, config()).listAll().isEmpty());
    }

    @Test
    void successAndV3HaveNoDiagnostics() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertTrue(ReasonProperties.build(connection, MqttVersion.MQTT_5.protocolLevel(),
                0x00, config()).listAll().isEmpty());
        assertTrue(ReasonProperties.build(connection, MqttVersion.MQTT_3_1_1.protocolLevel(),
                0x87, config()).listAll().isEmpty());
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ReasonPropertiesTest test`
Expected: 编译失败，`ReasonProperties`/配置/连接方法不存在。

- [x] **Step 3: 修改 `MqttConfiguration`**

在 `assignedClientIdPrefix` 后新增：

```java
    /**
     * CONNACK Response Information；null 或空表示不下发
     */
    private String responseInformation;

    /**
     * 是否在错误路径附带 Reason String
     */
    private Boolean reasonStringEnabled = true;

    /**
     * 按 reason code 覆盖默认 Reason String
     */
    private Map<Integer, String> reasonStrings = new java.util.HashMap<>();

    /**
     * 控制包附加 User Property
     */
    private Map<String, String> serverUserProperties = new java.util.HashMap<>();
```

- [x] **Step 4: 修改 `MqttConnection`**

在 `maximumQos` 后新增字段：

```java
    /** 客户端 Request Problem Information，默认 true */
    private volatile boolean requestProblemInformation = true;
    /** 客户端 Request Response Information，默认 false */
    private volatile boolean requestResponseInformation;
```

新增方法（类为 `@Getter`，布尔字段会生成 `isRequestProblemInformation`/`isRequestResponseInformation`；Setter 手写）：

```java
    /**
     * 设置客户端 Request Problem Information
     *
     * @param requestProblemInformation 是否允许诊断属性
     */
    public void setRequestProblemInformation(boolean requestProblemInformation) {
        this.requestProblemInformation = requestProblemInformation;
    }

    /**
     * 设置客户端 Request Response Information
     *
     * @param requestResponseInformation 是否请求 Response Information
     */
    public void setRequestResponseInformation(boolean requestResponseInformation) {
        this.requestResponseInformation = requestResponseInformation;
    }
```

- [x] **Step 5: 新增 `ReasonProperties`**

```java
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
     * @param connection     来源连接，可空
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
```

- [x] **Step 6: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=ReasonPropertiesTest test`
Expected: 通过。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/ReasonProperties.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/ReasonPropertiesTest.java
git commit -m "feat(v5): 新增诊断属性配置与连接级请求标志"
```

- [x] **Step 8: 质量审查修复**

1. `ReasonProperties.build`/`buildAlways` 入口先做 `int code = reasonCode & 0xFF;`，避免 Netty `byte` 原因码符号扩展（0x87 → -121）被 `< 0x80` 吞掉；gate 与默认文案查找均使用 `code`。
2. `buildAlways` 删除未使用的 `connection` 参数，签名为 `buildAlways(byte protocolVersion, int reasonCode, MqttConfiguration config)`。
3. `buildInternal` 末尾返回 `properties.isEmpty() ? MqttProperties.NO_PROPERTIES : properties`。
4. 默认文案改用 `Map.ofEntries` 覆盖 0x80–0xA2 常用标准码。
5. `MqttConfiguration.reasonStringEnabled` 改为原生 `boolean`；两个 Map 改 `LinkedHashMap`；`responseInformation` Javadoc 注明由 ConnectProcessor 直接构造。
6. 测试补有符号 byte、默认文案回退、空属性归一化、null config、`buildAlways` v3/成功码抑制。

提交：`fix(v5): 修正原因码有符号扩展与诊断属性归一化`。

---

## Task 7: `MqttMessageBuilder` 控制包属性重载

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java`

- [x] **Step 1: 写失败测试**

```java
    @Test
    void buildsAcksAndUnsubAckWithProperties() {
        MqttProperties diagnostics = new MqttProperties();
        diagnostics.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.REASON_STRING.value(), "boom"));

        MqttPubAckMessage pubAck = MqttMessageBuilder.publishAckMessage(1, (byte) 0x87, diagnostics);
        assertEquals(0x87, ((MqttPubReplyMessageVariableHeader) pubAck.variableHeader()).reasonCode() & 0xFF);
        assertEquals("boom", ((MqttProperties.StringProperty) ((MqttPubReplyMessageVariableHeader)
                pubAck.variableHeader()).properties().getProperty(
                MqttProperties.MqttPropertyType.REASON_STRING.value())).value());

        MqttUnsubAckMessage unsubAck = MqttMessageBuilder.unsubAckMessage(2,
                List.of(0x00, 0x11), diagnostics);
        MqttUnsubAckPayload payload = (MqttUnsubAckPayload) unsubAck.payload();
        assertEquals(List.of((short) 0x00, (short) 0x11),
                payload.unsubscribeReasonCodes());
        assertEquals("boom", ((MqttProperties.StringProperty) unsubAck
                .idAndPropertiesVariableHeader().properties().getProperty(
                        MqttProperties.MqttPropertyType.REASON_STRING.value())).value());
    }
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttMessageBuilderTest test`
Expected: 编译失败，重载不存在。

- [x] **Step 3: 修改 `MqttMessageBuilder`**

新增重载：

```java
    public static MqttPubAckMessage publishAckMessage(int messageId, byte reasonCode,
                                                      MqttProperties properties) {
        return ackMessage(MqttMessageType.PUBACK, messageId, false, reasonCode, properties);
    }

    public static MqttPubAckMessage publishRecMessage(int messageId, byte reasonCode,
                                                      MqttProperties properties) {
        return ackMessage(MqttMessageType.PUBREC, messageId, false, reasonCode, properties);
    }

    public static MqttPubAckMessage publishRelMessage(int messageId, byte reasonCode,
                                                      MqttProperties properties) {
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.PUBREL, false,
                MqttQoS.AT_LEAST_ONCE, false, 0x02);
        return new MqttPubAckMessage(fixed, new MqttPubReplyMessageVariableHeader(
                messageId, reasonCode, properties == null ? MqttProperties.NO_PROPERTIES : properties));
    }

    public static MqttPubAckMessage publishCompMessage(int messageId, byte reasonCode,
                                                       MqttProperties properties) {
        return ackMessage(MqttMessageType.PUBCOMP, messageId, false, reasonCode, properties);
    }

    private static MqttPubAckMessage ackMessage(MqttMessageType mqttMessageType, int messageId,
                                                boolean isRetain, byte reasonCode,
                                                MqttProperties properties) {
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(mqttMessageType, false,
                MqttQoS.AT_MOST_ONCE, isRetain, 0x02);
        MqttPubReplyMessageVariableHeader from = new MqttPubReplyMessageVariableHeader(
                messageId, reasonCode,
                properties == null ? MqttProperties.NO_PROPERTIES : properties);
        return new MqttPubAckMessage(mqttFixedHeader, from);
    }
```

SUBACK/UNSUBACK：

```java
    public static MqttSubAckMessage subAckMessage(int messageId, List<Integer> qos,
                                                  MqttProperties properties) {
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.SUBACK, false,
                MqttQoS.AT_MOST_ONCE, false, 0);
        MqttMessageIdAndPropertiesVariableHeader header = new MqttMessageIdAndPropertiesVariableHeader(
                messageId, properties == null ? MqttProperties.NO_PROPERTIES : properties);
        return new MqttSubAckMessage(fixed, header, new MqttSubAckPayload(qos));
    }

    public static MqttUnsubAckMessage unsubAckMessage(int messageId, List<Integer> reasonCodes,
                                                      MqttProperties properties) {
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.UNSUBACK, false,
                MqttQoS.AT_MOST_ONCE, false, 0x02);
        MqttMessageIdAndPropertiesVariableHeader header = new MqttMessageIdAndPropertiesVariableHeader(
                messageId, properties == null ? MqttProperties.NO_PROPERTIES : properties);
        List<Short> codes = new java.util.ArrayList<>(reasonCodes.size());
        for (Integer code : reasonCodes) {
            codes.add(code.shortValue());
        }
        return new MqttUnsubAckMessage(fixed, header, new MqttUnsubAckPayload(codes));
    }
```

DISCONNECT：

```java
    public static MqttMessage disconnectMessage(byte reasonCode, MqttProperties properties) {
        return io.netty.handler.codec.mqtt.MqttMessageBuilders.disconnect()
                .reasonCode(reasonCode)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
    }
```

补充 import `MqttUnsubAckPayload`、`MqttMessageIdAndPropertiesVariableHeader`（若未导入）。

- [x] **Step 4: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=MqttMessageBuilderTest test`
Expected: 通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java
git commit -m "feat(v5): 控制包构造支持属性与 per-filter 原因码"
```

- [x] **Step 6: 质量审查修复**

1. 测试补 PUBREL fixed header 为 QoS1、UNSUBACK `0x00/0x87`（覆盖 >0x7F）以及 PUBREC/PUBCOMP/SUBACK/DISCONNECT 最小属性断言。
2. `publishRelMessage` 注释说明不能复用 `ackMessage`（PUBREL 需 QoS1/0x02）。
3. `unsubAckMessage` Javadoc 标明仅用于 MQTT 5、原因码数量与 filter 数一致、合法码范围。
4. `disconnectMessage(byte)` 委托新重载；新重载使用已导入的 `MqttMessageBuilders`。

提交：`test(v5): 补控制包原因码与属性构造覆盖`。

---

## Task 8: PUBACK/PUBREC/PUBCOMP Reason Code

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessorTest.java`

- [x] **Step 1: 在 `MqttConnection` 增加 DISCONNECT 属性重载**

```java
    public void closeWithDisconnect(byte reasonCode) {
        closeWithDisconnect(reasonCode, MqttProperties.NO_PROPERTIES);
    }

    public void closeWithDisconnect(byte reasonCode, MqttProperties properties) {
        if (isV5()) {
            writeAndClose(MqttMessageBuilder.disconnectMessage(reasonCode, properties));
        } else {
            close();
        }
    }
```

保留 `writeAndClose` 的先写后关语义（flush 完成后再关闭），不要改成 `write` + `close`。补充 `MqttProperties` import。

- [x] **Step 2: 写失败测试 `PublishProcessorTest`**

```java
    @Test
    void noMatchingSubscribersUsesNoMatchingSubscribersReasonCode() {
        assertEquals((byte) 0x10, PublishProcessor.publishSuccessReasonCode(0));
        assertEquals((byte) 0x00, PublishProcessor.publishSuccessReasonCode(2));
    }
```

新增静态方法后即可通过。网络层会在 Task 12 验证实际报文。

- [x] **Step 3: 新建 `CommonProcessorTest`**

```java
package plus.jmqx.broker.mqtt.message.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CommonProcessorTest {

    @Test
    void missingPubRelCacheUsesPacketIdentifierNotFound() {
        assertEquals((byte) 0x92, CommonProcessor.pubCompReasonCode(false));
        assertEquals((byte) 0x00, CommonProcessor.pubCompReasonCode(true));
    }
}
```

- [x] **Step 4: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest,CommonProcessorTest test`
Expected: 编译失败，方法不存在。

- [x] **Step 5: 修改 `PublishProcessor`**

新增静态方法：

```java
    /**
     * PUBACK/PUBREC 成功路径原因码
     *
     * @param matchCount 匹配订阅数
     * @return 0x10=无匹配订阅，0x00=有匹配
     */
    static byte publishSuccessReasonCode(int matchCount) {
        return matchCount == 0 ? (byte) 0x10 : (byte) 0x00;
    }

    /**
     * 构造 v5 成功/失败 PUBACK 或 PUBREC
     */
    private static MqttMessage publishReply(MqttSession session, MqttQoS qos, int packetId,
                                            byte reasonCode, MqttProperties diagnostics) {
        if (session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()) {
            return qos == MqttQoS.AT_LEAST_ONCE
                    ? MqttMessageBuilder.publishAckMessage(packetId)
                    : MqttMessageBuilder.publishRecMessage(packetId);
        }
        return qos == MqttQoS.AT_LEAST_ONCE
                ? MqttMessageBuilder.publishAckMessage(packetId, reasonCode, diagnostics)
                : MqttMessageBuilder.publishRecMessage(packetId, reasonCode, diagnostics);
    }
```

修改 ACL 拒绝 `sendRejectAck`：

```java
    private void sendRejectAck(MqttSession session, MqttConnection source,
                               MqttQoS qos, int packetId, MqttConfiguration config) {
        if (session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()
                || qos == MqttQoS.AT_MOST_ONCE) {
            return;
        }
        MqttProperties diagnostics = ReasonProperties.build(source,
                session.getProtocolVersion(), 0x87, config);
        session.write(publishReply(session, qos, packetId, (byte) 0x87, diagnostics), false);
    }
```

同步修改 `rejectPublish` 与全部调用点：

```java
    private void rejectPublish(MqttSession session, MqttConnection source,
                               MqttPublishMessage message, MqttConfiguration config) {
        MqttQoS qos = message.fixedHeader().qosLevel();
        int packetId = message.variableHeader().packetId();
        sendRejectAck(session, source, qos, packetId, config);
        releaseInbound(source, qos, packetId);
    }
```

`processAcl` 的同步与异步分支都改为 `rejectPublish(session, source, message, context.getConfiguration())`。

修改 QoS1 成功分支：

```java
            case AT_LEAST_ONCE:
                send(topics, ..., message, messageRegistry, publishProperties, expiryAtMillis);
                session.write(publishReply(session, qos, header.packetId(),
                        publishSuccessReasonCode(topics.size()), MqttProperties.NO_PROPERTIES), false);
                releaseInbound(source, qos, header.packetId());
                return;
```

修改 QoS2 PUBREC：

```java
                if (!session.cacheQos2Msg(...)) {
                    MqttProperties diagnostics = ReasonProperties.build(source,
                            session.getProtocolVersion(), 0x97, context.getConfiguration());
                    session.write(publishReply(session, qos, header.packetId(),
                            (byte) 0x97, diagnostics), false);
                    releaseInbound(...);
                    return;
                }
                session.write(publishReply(session, qos, header.packetId(),
                        publishSuccessReasonCode(topics.size()), MqttProperties.NO_PROPERTIES), false);
```

补充 import `ReasonProperties`、`MqttConfiguration`。

- [x] **Step 6: 修改 `CommonProcessor`**

新增静态方法：

```java
    /**
     * PUBCOMP 原因码
     *
     * @param cached 是否存在 PUBREL 对应的 QoS2 缓存
     * @return 0x00=成功，0x92=packetId 不存在
     */
    static byte pubCompReasonCode(boolean cached) {
        return cached ? (byte) 0x00 : (byte) 0x92;
    }
```

PUBREL 结束处：

```java
                MqttProperties diagnostics = ReasonProperties.build(wrapper.getConnection(),
                        session.getProtocolVersion(), pubCompReasonCode(cached),
                        context.getConfiguration());
                session.write(MqttMessageBuilder.publishCompMessage(
                        header2.messageId(), pubCompReasonCode(cached), diagnostics), false);
```

v3 时 `publishCompMessage(int)` 旧形态；用条件：

```java
                if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
                    MqttProperties diagnostics = ReasonProperties.build(wrapper.getConnection(),
                            session.getProtocolVersion(), pubCompReasonCode(cached),
                            context.getConfiguration());
                    session.write(MqttMessageBuilder.publishCompMessage(
                            header2.messageId(), pubCompReasonCode(cached), diagnostics), false);
                } else {
                    session.write(MqttMessageBuilder.publishCompMessage(header2.messageId()), false);
                }
```

补充 import `MqttVersion`、`ReasonProperties`。

- [x] **Step 7: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest,CommonProcessorTest test`
Expected: 通过。

- [x] **Step 8: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessorTest.java
git commit -m "feat(v5): PUBACK/PUBREC/PUBCOMP 原因码与诊断属性"
```

- [x] **Step 9: 质量审查修复**

1. QoS2 配额分支门禁改 `source != null && session.getProtocolVersion() == MQTT_5`，与 `publishReply` 的报文形态判定一致。
2. `ReasonProperties.build/buildAlways` 的 config 参数类型改为 `Configuration`，内部 `instanceof MqttConfiguration` 归一，消除调用方强转。
3. 原因码改用 `MqttReasonCodes.PubAck/PubRec/PubComp` 常量。

提交：`refactor(v5): 统一诊断配置传递与原因码常量`。

---

## Task 9: UNSUBACK per-filter Reason Code

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessorTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttUnsubscribeMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class UnsubscribeProcessorTest {

    @Test
    void buildsSuccessAndNoSubscriptionExistedCodes() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.putSubscription(new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
                        .SEND_AT_SUBSCRIBE, null));

        List<Integer> codes = UnsubscribeProcessor.removeSubscriptions(session, null,
                List.of("a/b", "missing/topic"));

        assertEquals(List.of(0x00, 0x11), codes);
    }
}
```

补充 `MqttQoS` import。`removeSubscriptions` 为新增静态方法，测试不依赖 context/registry 的复杂装配。

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=UnsubscribeProcessorTest test`
Expected: 编译失败，方法不存在。

- [x] **Step 3: 修改 `UnsubscribeProcessor`**

新增静态方法：

```java
    /**
     * 删除订阅并返回 per-filter 原因码
     *
     * @param session       会话
     * @param topicRegistry 主题注册中心，可空（测试）
     * @param topics        filter 列表
     * @return 原因码列表，顺序与 topics 一致
     */
    static List<Integer> removeSubscriptions(MqttSession session, TopicRegistry topicRegistry,
                                             List<String> topics) {
        List<Integer> reasonCodes = new ArrayList<>(topics.size());
        for (String filter : topics) {
            // registry-first：先删注册表再删会话索引，避免并发重订阅后路由丢失
            if (topicRegistry != null) {
                topicRegistry.removeSubscribeTopic(new SubscribeTopic(
                        filter, MqttQoS.AT_MOST_ONCE, session));
            }
            boolean existed = session.removeSubscription(filter) != null;
            reasonCodes.add(existed
                    ? (int) MqttReasonCodes.UnsubAck.SUCCESS.byteValue()
                    : (int) MqttReasonCodes.UnsubAck.NO_SUBSCRIPTION_EXISTED.byteValue());
        }
        return reasonCodes;
    }
```

`process` 改为：

```java
        List<String> topics = msg.payload().topics();
        List<Integer> reasonCodes = removeSubscriptions(session, topicRegistry, topics);
        for (int i = 0; i < topics.size(); i++) {
            if (reasonCodes.get(i) == 0x00) {
                clusterUnsubscribe(context, topics.get(i));
            }
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            session.write(MqttMessageBuilder.unsubAckMessage(
                    msg.variableHeader().messageId(), reasonCodes, MqttProperties.NO_PROPERTIES), false);
        } else {
            session.write(MqttMessageBuilder.unsubAckMessage(msg.variableHeader().messageId()), false);
        }
```

补充 import `MqttProperties`、`MqttVersion`。

- [x] **Step 4: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=UnsubscribeProcessorTest test`
Expected: 通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessorTest.java
git commit -m "feat(v5): UNSUBACK 按 filter 返回原因码"
```

---

## Task 10: CONNECT 请求标志、CONNACK Response Information 与拒绝诊断

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java`

- [x] **Step 1: 写失败测试**

```java
    @Test
    void parsesRequestInformationFlags() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION.value(), 0));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION.value(), 1));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        ConnectProcessor.ClientProperties parsed = ConnectProcessor.ClientProperties.parse(header);

        assertFalse(parsed.requestProblemInformation());
        assertTrue(parsed.requestResponseInformation());
    }

    @Test
    void rejectsInvalidRequestInformationValue() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION.value(), 2));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        assertNull(ConnectProcessor.ClientProperties.parse(header));
    }
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorTest test`
Expected: 编译失败，record 无新组件。

- [x] **Step 3: 修改 `ClientProperties`**

```java
    record ClientProperties(int maximumPacketSize, int receiveMaximum, int topicAliasMaximum,
                            boolean requestProblemInformation,
                            boolean requestResponseInformation) {

        static final ClientProperties DEFAULT = new ClientProperties(0,
                ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM, 0, true, false);

        static ClientProperties parse(MqttConnectVariableHeader header) {
            if (header == null) {
                return DEFAULT;
            }
            MqttProperties properties = header.properties();
            Long maximumPacketSize = MqttPropertiesUtils.getUnsignedInt(properties,
                    MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE);
            if (maximumPacketSize != null && maximumPacketSize == 0) {
                return null;
            }
            Long receiveMaximum = MqttPropertiesUtils.getUnsignedInt(properties,
                    MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM);
            if (receiveMaximum != null && receiveMaximum == 0) {
                return null;
            }
            Integer requestProblem = MqttPropertiesUtils.getInt(properties,
                    MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION);
            if (requestProblem != null && requestProblem != 0 && requestProblem != 1) {
                return null;
            }
            Integer requestResponse = MqttPropertiesUtils.getInt(properties,
                    MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION);
            if (requestResponse != null && requestResponse != 0 && requestResponse != 1) {
                return null;
            }
            Long topicAliasMaximum = MqttPropertiesUtils.getUnsignedInt(properties,
                    MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM);
            int maxPacket = maximumPacketSize == null ? 0
                    : (int) Math.min(maximumPacketSize, 268435455);
            int receive = receiveMaximum == null ? ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM
                    : (int) Math.min(receiveMaximum, ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM);
            int alias = topicAliasMaximum == null ? 0
                    : (int) Math.min(topicAliasMaximum, ServerCapabilities.MAX_TOPIC_ALIAS_MAXIMUM);
            return new ClientProperties(maxPacket, receive, alias,
                    requestProblem == null || requestProblem == 1,
                    requestResponse != null && requestResponse == 1);
        }
    }
```

- [x] **Step 4: 在 `process` 中写入连接标志**

在 `ClientProperties.parse(header)` 非空校验通过后：

```java
        ClientProperties clientProperties = mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                ? ClientProperties.parse(header) : ClientProperties.DEFAULT;
        ...
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel() && source != null) {
            applyRequestInformationFlags(source, clientProperties);
        }
```

```java
    /**
     * 将 CONNECT 的请求信息标志写入来源连接
     *
     * @param source     本次 CONNECT 的来源连接
     * @param properties 客户端属性
     */
    static void applyRequestInformationFlags(MqttConnection source, ClientProperties properties) {
        source.setRequestProblemInformation(properties.requestProblemInformation());
        source.setRequestResponseInformation(properties.requestResponseInformation());
    }
```

注意：`sourceConnection(...)` 已在入口完成「wrapper 连接，否则会话当前绑定」的一次性快照，这里**只写 `source`**，不得再次读取 `session.getMqttConnection()`——并发 takeover 时二次读取会把本次 CONNECT 的标志写到未发送该报文的另一条连接上。`doAfterAuthenticated` 中再次解析用于流控；标志写入只做一次即可，保留早期写入。

- [x] **Step 5: CONNACK 增加 Response Information（受报文预算约束）**

Response Information 是服务端可选的响应属性，不得因为加入它而把成功 CONNACK 推过客户端声明的 Maximum Packet Size。把成功 CONNACK 的构造从 `ok(...)` 抽成 `successConnAck(...)`：先构造不含 Response Information 的基础包；仅当附加后的候选包不超限时才采用带该属性的版本；基础包本身超限时仍由 `ok` 关闭连接。

```java
    static MqttConnAckMessage successConnAck(MqttConnection connection, MqttSession session,
                                             ConnectResult result, ServerCapabilities capabilities,
                                             byte mqttVersion, String responseInformation) {
        MqttProperties extra = null;
        boolean includeResponseInformation = false;
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
            String assignedClientId = result.assignedClientId();
            boolean expiryChanged = result.sessionExpiryInterval() != session.getConnectSessionExpiry()
                    && result.sessionExpiryInterval() != Long.MAX_VALUE;
            includeResponseInformation = connection.isRequestResponseInformation()
                    && responseInformation != null && !responseInformation.isEmpty();
            if (assignedClientId != null || expiryChanged) {
                extra = new MqttProperties();
                if (assignedClientId != null) {
                    extra.add(new MqttProperties.StringProperty(
                            MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value(), assignedClientId));
                }
                if (expiryChanged) {
                    extra.add(new MqttProperties.IntegerProperty(
                            MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(),
                            (int) result.sessionExpiryInterval()));
                }
            }
        }
        // MQTT 3.1 的 CONNACK byte1 bit0 是保留位，不写 sessionPresent
        boolean sessionPresent = result.sessionPresent()
                && mqttVersion != MqttVersion.MQTT_3_1.protocolLevel();
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, mqttVersion, sessionPresent, extra, capabilities);
        if (includeResponseInformation) {
            MqttProperties withResponse = new MqttProperties();
            if (extra != null) {
                for (MqttProperties.MqttProperty<?> property : extra.listAll()) {
                    withResponse.add(property);
                }
            }
            withResponse.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.RESPONSE_INFORMATION.value(), responseInformation));
            MqttConnAckMessage candidate = MqttMessageBuilder.connectAckMessage(
                    MqttConnectReturnCode.CONNECTION_ACCEPTED, mqttVersion, sessionPresent,
                    withResponse, capabilities);
            if (!connAckExceedsLimit(mqttVersion, candidate, connection.getClientMaximumPacketSize())) {
                ack = candidate;
            }
        }
        return ack;
    }
```

`ok(...)` 中相应改为：

```java
        MqttConnAckMessage ack = successConnAck(connection, session, result, capabilities, mqttVersion,
                context.getConfiguration().getResponseInformation());
        int clientMaximumPacketSize = connection.getClientMaximumPacketSize();
        if (connAckExceedsLimit(mqttVersion, ack, clientMaximumPacketSize)) {
            ...原有关闭逻辑不变...
        }
```

- [x] **Step 6: 拒绝路径附带诊断属性（先映射后构诊断）**

`rejected` 收到的可能是 v3 语义拒绝码（0x01–0x05），而 `ReasonProperties.buildAlways` 对 `< 0x80` 返回空属性；`connectAckMessage` 的 v3→v5 映射发生在其后。因此必须在构造诊断**之前**完成映射。先在 `MqttMessageBuilder` 抽出映射并让 `connectAckMessage` 复用：

```java
    public static MqttConnectReturnCode v5ConnectReturnCode(MqttConnectReturnCode connectReturnCode) {
        switch (connectReturnCode) {
            case CONNECTION_REFUSED_IDENTIFIER_REJECTED:
                return MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID;
            case CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION:
                return MqttConnectReturnCode.CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION;
            case CONNECTION_REFUSED_SERVER_UNAVAILABLE:
                return MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE_5;
            case CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD:
                return MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD;
            case CONNECTION_REFUSED_NOT_AUTHORIZED:
                return MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5;
            default:
                return connectReturnCode;
        }
    }
```

`connectAckMessage` 中原 switch 块替换为 `connectReturnCode = v5ConnectReturnCode(connectReturnCode);`。再把拒绝 ack 构造抽成可测静态方法：

```java
    static MqttConnAckMessage rejectedConnAck(byte mqttVersion, MqttConnectReturnCode code,
                                              MqttConfiguration config) {
        MqttProperties diagnostics = null;
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
            MqttConnectReturnCode effective = MqttMessageBuilder.v5ConnectReturnCode(code);
            diagnostics = ReasonProperties.buildAlways(mqttVersion, effective.byteValue() & 0xFF, config);
        }
        return MqttMessageBuilder.connectAckMessage(code, mqttVersion, false, diagnostics, null);
    }
```

`rejected` 中改为 `MqttConnAckMessage ack = rejectedConnAck(mqttVersion, code, config);`，投递逻辑不变。更新全部调用点为 `rejected(source, session, mqttVersion, code, context.getConfiguration())`；`context` 在 `process`/`doAfterAuthenticated` 均可用。

- [x] **Step 7: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorTest test`
Expected: 通过。

- [x] **Step 8: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java
git commit -m "feat(v5): CONNACK Response Information 与拒绝诊断"
```

复审补充的测试（已完成，随修复提交 `3b704f2`）：拒绝 CONNACK 映射后诊断与 User Property、v3 拒绝行为不变、请求标志写入来源连接、成功 CONNACK 三属性合并、Response Information 预算省略且其余属性保留、默认值/非法 Response 标志断言。

---

## Task 11: Response Topic 校验与 Request/Response 属性透传

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java`

- [x] **Step 1: 写失败测试**

```java
    @Test
    void detectsInvalidResponseTopics() {
        MqttProperties valid = new MqttProperties();
        valid.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/t"));
        assertFalse(PublishProcessor.hasInvalidResponseTopic(message(valid)));

        MqttProperties wildcard = new MqttProperties();
        wildcard.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "r/+"));
        assertTrue(PublishProcessor.hasInvalidResponseTopic(message(wildcard)));

        MqttProperties empty = new MqttProperties();
        empty.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), ""));
        assertTrue(PublishProcessor.hasInvalidResponseTopic(message(empty)));
    }

    private static MqttPublishMessage message(MqttProperties properties) {
        return MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE, false, 1,
                "p/t", io.netty.buffer.Unpooled.wrappedBuffer(new byte[]{1}), properties);
    }
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest test`
Expected: 编译失败，方法不存在。

- [x] **Step 3: 修改 `PublishProcessor`**

新增静态方法：

```java
    /**
     * 判断 Response Topic 是否非法（空或包含通配符）
     *
     * @param message 发布消息
     * @return 是否非法
     */
    static boolean hasInvalidResponseTopic(MqttPublishMessage message) {
        MqttPublishVariableHeader header = message.variableHeader();
        if (header == null || header.properties() == null) {
            return false;
        }
        String responseTopic = MqttPropertiesUtils.getString(header.properties(),
                MqttProperties.MqttPropertyType.RESPONSE_TOPIC);
        return responseTopic != null
                && (responseTopic.isEmpty()
                || responseTopic.indexOf('+') >= 0 || responseTopic.indexOf('#') >= 0);
    }
```

在 `process` 的外部 v5 校验段（Subscription Identifier 检查之后）调用可测的拒绝方法：

```java
                // Response Topic 不得为空或包含通配符；非法时按 Topic Name Invalid 处理
                if (rejectInvalidResponseTopic(source, session, message, context.getConfiguration())) {
                    return;
                }
```

```java
    /**
     * 拒绝非法 Response Topic：v5 QoS0 断开连接，QoS1/2 回 Topic Name Invalid
     *
     * @param source  来源连接
     * @param session 会话
     * @param message 发布消息
     * @param config  配置
     * @return 是否已拒绝
     */
    static boolean rejectInvalidResponseTopic(MqttConnection source, MqttSession session,
                                              MqttPublishMessage message, Configuration config) {
        if (!source.isV5() || !hasInvalidResponseTopic(message)) {
            return false;
        }
        MetricsManagerHolder.get().recordDroppedMessage("topic_name_invalid");
        int qos = message.fixedHeader().qosLevel().value();
        int packetId = message.variableHeader().packetId();
        if (qos == 0) {
            source.closeWithDisconnect(MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue());
        } else {
            byte reasonCode = MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue();
            MqttProperties diagnostics = ReasonProperties.build(source, session.getProtocolVersion(),
                    reasonCode, config);
            session.write(qos == 1
                    ? MqttMessageBuilder.publishAckMessage(packetId, reasonCode, diagnostics)
                    : MqttMessageBuilder.publishRecMessage(packetId, reasonCode, diagnostics), false);
        }
        return true;
    }
```

**不要调用 `releaseInbound`**：校验位于 `tryAcquireInbound` 之前，本次报文从未登记入站配额；`releaseInbound` 按 packetId 删除登记，会误删同一 packetId 上另一条在途合法消息的配额，导致 Receive Maximum 少计。

补充 import `MqttPropertiesUtils`、`ReasonProperties`。

- [x] **Step 4: 补单元测试并运行**

除 `hasInvalidResponseTopic` 的合法/`+`/`#`/空串/无属性/null header 用例外，还需覆盖 process 级拒绝行为（设计规范 §10.1）：QoS0 DISCONNECT 0x82、QoS1 PUBACK 0x90、QoS2 PUBREC 0x90、Request Problem Information=0 抑制 Reason String、v3/合法不触发、拒绝不消耗/误释放入站配额、`process` 在 ACL 与配额之前拦截。

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest test`
Expected: 通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java
git commit -m "feat(v5): 校验 Response Topic 并透传请求响应属性"
```

复审修复提交（已包含）：`41d3cfd` 删除错误的 `releaseInbound` 并补配额回归；`04d2088` 修正 process 级配额断言为被拒报文 packetId。

---

## Task 12: 网络闭环 `Mqtt5PropertyPersistenceTest`

**Files:**
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5PropertyPersistenceTest.java`

- [x] **Step 1: 扩展 `RawMqttClient`**

新增：

```java
    /**
     * 发送 UNSUBSCRIBE 并等待 UNSUBACK
     *
     * @param messageId 报文标识
     * @param topics    主题过滤器
     * @return UNSUBACK
     */
    public MqttUnsubAckMessage unsubscribeAndAwait(int messageId, String... topics) {
        MqttMessageBuilders.UnsubscribeBuilder builder = MqttMessageBuilders.unsubscribe()
                .messageId(messageId);
        for (String topic : topics) {
            builder.addTopicFilter(topic);
        }
        writeAndFlush(builder.build());
        MqttUnsubAckMessage ack = (MqttUnsubAckMessage) awaitMessage(
                msg -> msg instanceof MqttUnsubAckMessage
                        && ((MqttUnsubAckMessage) msg).variableHeader().messageId() == messageId,
                Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("UNSUBACK timeout: " + messageId);
        }
        return ack;
    }

    /**
     * 发布并等待 PUBACK（带属性）
     *
     * @param topic      主题
     * @param payload    负载
     * @param qos        QoS
     * @param properties 属性
     * @return 报文标识
     */
    public int publishAndAwaitAck(String topic, String payload, MqttQoS qos,
                                  MqttProperties properties) {
        int messageId = publish(topic, payload.getBytes(StandardCharsets.UTF_8), qos, properties);
        awaitPubAck(messageId);
        return messageId;
    }
```

补充 import `MqttUnsubAckMessage`、`MqttUnsubscribeMessage`（`MqttUnsubscribeMessage` 若不再直接引用可省略）。

- [x] **Step 2: 写网络测试**

```java
package plus.jmqx.broker.mqtt;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttUnsubAckMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.support.RawMqttClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CORRELATION_DATA;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RESPONSE_INFORMATION;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RESPONSE_TOPIC;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REASON_STRING;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.USER_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(120)
class Mqtt5PropertyPersistenceTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private static int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static MqttConfiguration config(int port) {
        MqttConfiguration config = new MqttConfiguration();
        config.setSslEnable(false);
        config.setWiretap(false);
        config.setPort(port);
        config.setSecurePort(-1);
        config.setWebsocketPort(-1);
        config.setWebsocketSecurePort(-1);
        config.setSessionExpirySweepIntervalMillis(100L);
        config.setMaxExpiryTasksPerTick(1000);
        config.setReasonStringEnabled(true);
        config.setServerUserProperties(java.util.Map.of("server", "jmqx"));
        config.getClusterConfig().setNamespace("jmqx-v5-props-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static MqttSubscriptionOption option(MqttQoS qos) {
        return new MqttSubscriptionOption(qos, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE);
    }

    private static MqttProperties fullProperties() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(PAYLOAD_FORMAT_INDICATOR.value(), 1));
        properties.add(new MqttProperties.StringProperty(CONTENT_TYPE.value(), "application/json"));
        properties.add(new MqttProperties.StringProperty(RESPONSE_TOPIC.value(), "r/topic"));
        properties.add(new MqttProperties.BinaryProperty(CORRELATION_DATA.value(), new byte[]{1, 2}));
        properties.add(new MqttProperties.UserProperty("trace", "a"));
        properties.add(new MqttProperties.UserProperty("trace", "b"));
        return properties;
    }

    private static MqttProperties withExpiry(MqttProperties properties, int seconds) {
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), seconds));
        return properties;
    }

    private static MqttPublishMessage receive(RawMqttClient client, String payload) {
        MqttPublishMessage message = client.awaitPublishPayload(payload, TIMEOUT);
        assertNotNull(message, "missing publish: " + payload);
        return message;
    }

    private static int replyReason(MqttMessage message) {
        return ((MqttPubReplyMessageVariableHeader) message.variableHeader()).reasonCode() & 0xFF;
    }

    private static MqttMessage awaitPubReply(RawMqttClient client, MqttMessageType type,
                                             int messageId) {
        MqttMessage message = client.awaitMessage(msg -> msg.fixedHeader().messageType() == type
                        && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == messageId,
                TIMEOUT);
        assertNotNull(message, type + " timeout: " + messageId);
        return message;
    }

    @Test
    void retainedMessageKeepsFullProperties() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient subscriber = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "props-ret-pub", true, 0, null);
            int id = publisher.publish("props/retain", "retained".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, fullProperties(), true);
            publisher.awaitPubAck(id);

            subscriber.connect(MqttVersion.MQTT_5, "props-ret-sub", true, 0, null);
            subscriber.subscribeAndAwait("props/retain", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            MqttPublishMessage received = receive(subscriber, "retained");
            try {
                MqttProperties properties = received.variableHeader().properties();
                assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                        PAYLOAD_FORMAT_INDICATOR.value())).value());
                assertEquals("application/json", ((MqttProperties.StringProperty) properties.getProperty(
                        CONTENT_TYPE.value())).value());
                assertEquals("r/topic", ((MqttProperties.StringProperty) properties.getProperty(
                        RESPONSE_TOPIC.value())).value());
                assertArrayEquals(new byte[]{1, 2}, ((MqttProperties.BinaryProperty) properties.getProperty(
                        CORRELATION_DATA.value())).value());
                assertEquals(2, properties.getProperties(USER_PROPERTY.value()).size());
            } finally {
                ReferenceCountUtil.release(received);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void offlineMessageKeepsFullProperties() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient first = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "props-off", true, 30, null);
            first.subscribeAndAwait("props/off", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            first.close();
            awaitStatus(config, "props-off", SessionStatus.OFFLINE);

            publisher.connect(MqttVersion.MQTT_5, "props-off-pub", true, 0, null);
            publisher.publishAndAwaitAck("props/off", "offline", MqttQoS.AT_LEAST_ONCE,
                    fullProperties());

            try (RawMqttClient resumed = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, "props-off",
                        false, 30, null);
                assertTrue(ack.variableHeader().isSessionPresent());
                MqttPublishMessage received = receive(resumed, "offline");
                try {
                    assertEquals("r/topic", ((MqttProperties.StringProperty) received.variableHeader()
                            .properties().getProperty(RESPONSE_TOPIC.value())).value());
                    assertEquals(2, received.variableHeader().properties()
                            .getProperties(USER_PROPERTY.value()).size());
                } finally {
                    ReferenceCountUtil.release(received);
                }
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void expiredOfflineMessageIsNotReplayed() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient first = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "props-exp", true, 30, null);
            first.subscribeAndAwait("props/exp", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            first.close();
            awaitStatus(config, "props-exp", SessionStatus.OFFLINE);

            publisher.connect(MqttVersion.MQTT_5, "props-exp-pub", true, 0, null);
            publisher.publishAndAwaitAck("props/exp", "expired", MqttQoS.AT_LEAST_ONCE,
                    withExpiry(new MqttProperties(), 1));
            Thread.sleep(1500L);

            try (RawMqttClient resumed = new RawMqttClient(config.getPort())) {
                resumed.connect(MqttVersion.MQTT_5, "props-exp", false, 30, null);
                assertNull(resumed.awaitPublish("props/exp", Duration.ofMillis(500)));
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void expiredRetainedMessageIsNotDelivered() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient subscriber = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "props-ret-exp-pub", true, 0, null);
            int id = publisher.publish("props/ret-exp", "gone".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, withExpiry(new MqttProperties(), 1), true);
            publisher.awaitPubAck(id);
            Thread.sleep(1500L);

            subscriber.connect(MqttVersion.MQTT_5, "props-ret-exp-sub", true, 0, null);
            subscriber.subscribeAndAwait("props/ret-exp", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            assertNull(subscriber.awaitPublish("props/ret-exp", Duration.ofMillis(500)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void noMatchingSubscribersUsesReasonCode() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient subscriber = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "props-ack", true, 0, null);
            int unmatched = publisher.publish("props/none", "x".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, MqttProperties.NO_PROPERTIES);
            assertEquals(0x10, replyReason(awaitPubReply(publisher,
                    MqttMessageType.PUBACK, unmatched)));

            subscriber.connect(MqttVersion.MQTT_5, "props-ack-sub", true, 0, null);
            subscriber.subscribeAndAwait("props/yes", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            int matched = publisher.publish("props/yes", "y".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, MqttProperties.NO_PROPERTIES);
            assertEquals(0x00, replyReason(awaitPubReply(publisher,
                    MqttMessageType.PUBACK, matched)));
            ReferenceCountUtil.release(receive(subscriber, "y"));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void unsubAckReturnsPerFilterReasonCodes() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "props-unsub", true, 0, null);
            client.subscribeAndAwait("unsub/a", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            MqttUnsubAckMessage ack = client.unsubscribeAndAwait(9, "unsub/a", "unsub/missing");
            assertEquals(List.of((short) 0x00, (short) 0x11),
                    ack.payload().unsubscribeReasonCodes());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void unknownPubRelUsesPacketIdentifierNotFound() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "props-pubrel", true, 0, null);
            client.write(new io.netty.handler.codec.mqtt.MqttMessage(
                    new io.netty.handler.codec.mqtt.MqttFixedHeader(MqttMessageType.PUBREL,
                            false, MqttQoS.AT_LEAST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(77)));
            MqttMessage pubComp = awaitPubReply(client, MqttMessageType.PUBCOMP, 77);
            assertEquals(0x92, replyReason(pubComp));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void expiredQos2MessageIsNotDeliveredOnPubRel() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient subscriber = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "props-q2exp-sub", true, 0, null);
            subscriber.subscribeAndAwait("props/q2exp", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "props-q2exp-pub", true, 0, null);

            MqttProperties properties = new MqttProperties();
            properties.add(new MqttProperties.IntegerProperty(
                    PUBLICATION_EXPIRY_INTERVAL.value(), 1));
            int id = publisher.publish("props/q2exp", "q2".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.EXACTLY_ONCE, properties);
            awaitPubReply(publisher, MqttMessageType.PUBREC, id);
            Thread.sleep(1500L);

            publisher.write(new io.netty.handler.codec.mqtt.MqttMessage(
                    new io.netty.handler.codec.mqtt.MqttFixedHeader(MqttMessageType.PUBREL,
                            false, MqttQoS.AT_LEAST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(id)));
            MqttMessage pubComp = awaitPubReply(publisher, MqttMessageType.PUBCOMP, id);
            assertEquals(0x00, replyReason(pubComp));
            assertNull(subscriber.awaitPublish("props/q2exp", Duration.ofMillis(500)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void connAckCarriesResponseInformationWhenRequested() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setResponseInformation("jmqx-response");
        Bootstrap broker = start(config);
        try (RawMqttClient requested = new RawMqttClient(config.getPort());
             RawMqttClient notRequested = new RawMqttClient(config.getPort())) {
            MqttProperties request = new MqttProperties();
            request.add(new MqttProperties.IntegerProperty(REQUEST_RESPONSE_INFORMATION.value(), 1));
            MqttConnAckMessage ack = requested.connect(MqttVersion.MQTT_5, "props-rri",
                    true, 0, null, request);
            assertEquals("jmqx-response", ((MqttProperties.StringProperty) ack.variableHeader()
                    .properties().getProperty(RESPONSE_INFORMATION.value())).value());

            MqttConnAckMessage plain = notRequested.connect(MqttVersion.MQTT_5, "props-rri-off",
                    true, 0, null);
            assertNull(plain.variableHeader().properties().getProperty(RESPONSE_INFORMATION.value()));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void problemInformationZeroSuppressesAckDiagnostics() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttProperties connectProperties = new MqttProperties();
            connectProperties.add(new MqttProperties.IntegerProperty(
                    REQUEST_PROBLEM_INFORMATION.value(), 0));
            client.connect(MqttVersion.MQTT_5, "props-no-problem", true, 0, null, connectProperties);

            MqttProperties publishProperties = new MqttProperties();
            publishProperties.add(new MqttProperties.StringProperty(RESPONSE_TOPIC.value(), "bad/+"));
            int id = client.publish("props/bad", "x".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, publishProperties);
            MqttMessage ack = awaitPubReply(client, MqttMessageType.PUBACK, id);
            assertEquals(0x90, replyReason(ack));
            MqttProperties properties = ((MqttPubReplyMessageVariableHeader) ack.variableHeader())
                    .properties();
            assertNull(properties.getProperty(REASON_STRING.value()));
            assertTrue(properties.getProperties(USER_PROPERTY.value()).isEmpty());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void invalidResponseTopicIsRejectedAndNotDelivered() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient subscriber = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "props-bad-sub", true, 0, null);
            subscriber.subscribeAndAwait("props/bad", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "props-bad-pub", true, 0, null);
            MqttProperties properties = new MqttProperties();
            properties.add(new MqttProperties.StringProperty(RESPONSE_TOPIC.value(), "bad/#"));
            int id = publisher.publish("props/bad", "bad".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, properties);
            MqttMessage ack = awaitPubReply(publisher, MqttMessageType.PUBACK, id);
            assertEquals(0x90, replyReason(ack));
            assertNull(subscriber.awaitPublish("props/bad", Duration.ofMillis(500)));
        } finally {
            broker.shutdown();
        }
    }

    private static void awaitStatus(MqttConfiguration config, String clientId, SessionStatus status) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            ReceiveContext<?> context = NamespaceContextHolder.get(
                    config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                    .getContext();
            MqttSession session = context == null ? null
                    : context.getSessionRegistry().get(clientId);
            if (session != null && session.getStatus() == status) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        throw new AssertionError("session " + clientId + " not " + status);
    }
}
```

注意：`publishAndAwaitAck(String, String, MqttQoS, MqttProperties)` 重载需在 `RawMqttClient` 中新增；实现为调用 5 参 publish 后 `awaitPubAck`：

```java
    public int publishAndAwaitAck(String topic, String payload, MqttQoS qos,
                                  MqttProperties properties) {
        int messageId = publish(topic, payload.getBytes(StandardCharsets.UTF_8), qos, properties);
        awaitPubAck(messageId);
        return messageId;
    }
```

- [x] **Step 3: 运行网络测试**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5PropertyPersistenceTest -Djmqx.network.tests=true test`
Expected: 12 个用例全部通过。

- [x] **Step 4: 提交**

```bash
git add jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5PropertyPersistenceTest.java
git commit -m "test(v5): 属性持久化与诊断 Reason Code 网络闭环"
```

实际实现与复审差异（已完成）：

- 用例数 11 → 12，新增 `problemInformationDefaultCarriesAckDiagnostics`：默认 Request Problem Information=1 时，非法 Response Topic 的 PUBACK 0x90 携带 Reason String 与 `server=jmqx` User Property，与 RPI=0 抑制用例形成正反。
- 三处过期用例统一为 `PUBLICATION_EXPIRY_INTERVAL=2` + `Thread.sleep(3000L)`，对齐设计规范 §10.2；负向等待统一 1s，新增 `assertNoPublish` 在失败路径释放意外报文。
- retained/offline 正向用例发布 `expiry=30`，收到后断言下发剩余值为 29–30，避免负向用例因消息未入队而空转；离线属性断言补齐 Payload Format/Content Type/Correlation Data 与重复 User Property 顺序。
- `expiredOfflineMessageIsNotReplayed` 重连后断言 `sessionPresent=true`；`awaitStatus` 中断改为抛 `AssertionError`；`awaitPubReply` 谓词先 `instanceof`；`publishAndAwaitAck` Javadoc 注明仅适用于 QoS1。
- 提交：`6022e3a`（实现）、`93c7a6a`（规格补齐）、`c85b60f`（正向对照与加固）。

---

## Task 13: 回归、基准与文档

**Files:**
- Modify: `jmqx-broker/README.md`
- Modify: `docs/superpowers/specs/2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence-design.md`
- Modify: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`
- Modify: `docs/superpowers/plans/2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence.md`

- [x] **Step 1: 运行全量测试**

```bash
mvn -pl jmqx-broker test
mvn -pl jmqx-broker -Djmqx.network.tests=true test
mvn -pl jmqx-broker -Djmqx.integration.tests=true test
mvn -pl jmqx-client -am -Djmqx.integration.tests=true test
mvn -pl jmqx-client -Dtest='*IT' test
```

Expected: 全绿；记录每组 Tests run/Failures/Errors/Skipped。

- [x] **Step 2: 基准对比**

基线：Phase D 前 HEAD（开始 Phase D 前的提交 `e88fbc7` 的父提交 `98731a2`）。用临时 worktree：

```bash
git worktree add /tmp/jmqx-phase-d-baseline 98731a2
```

基线与 HEAD 各跑 3 次：

```bash
mvn -pl jmqx-broker -Dtest=MqttLoadBenchmarkTest -Djmqx.benchmark.tests=true -DfailIfNoTests=false test
```

取中位数，要求 HEAD ≥ 基线 90%；记录原始值、中位数、ratio、环境。清理 worktree：

```bash
git worktree remove /tmp/jmqx-phase-d-baseline --force
```

- [x] **Step 3: 更新 README**

- `User Property（PUBLISH）` 行：改为全部 PUBLISH 属性在线/离线/保留全链路保真；注明 Topic Alias 不持久化。
- `CONNACK 其它 Properties` 行：补充 Response Information（按 Request Response Information 下发）。
- `UNSUBACK / 成功路径 PUB* Reason Code` 行：改 ✅，说明 `0x00/0x10/0x11/0x92/0x90/0x87/0x97`。
- `Reason String / 控制包 User Property` 行：改 ✅，说明默认仅错误路径、受 Request Problem Information 控制、可配置。
- `Request/Response（Response Topic / Correlation Data 等）` 行：改 ✅，说明属性透传 + CONNACK Response Information，不含完整 RPC。
- 新增或更新 `Message Expiry` 行（若表格无该行则新增）：绝对 deadline + 投递回填剩余值 + 保留消息惰性清理。

- [x] **Step 4: 更新设计/路线图/计划**

- 设计文档顶部状态改为“已实现并通过验收（日期）”；§10.3 勾选验收清单并写入基准数字；§11 残余按实际实现更新。
- 路线图顶部与 §2 状态改为 D 已完成（日期），新增 `### Phase D 诊断与属性持久化`，写明回归与基准比例。
- 计划文档所有 `- [ ]` 改为 `- [x]`。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/README.md \
        docs/superpowers/plans/2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence.md \
        docs/superpowers/specs/2026-12-05-jmqx-mqtt5-phase-d-diagnostics-property-persistence-design.md \
        docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md
git commit -m "docs(v5): Phase D 诊断与属性持久化验收完成"
```

---

## 终审修复（2026-12-06）

Phase D 验收后跨模块终审发现集群属性编解码、扩散顺序、QoS2 接受顺序与诊断属性缺口，作为补丁完成（详见 `2026-12-06-jmqx-phase-d-final-review-fixes.md`）：

- Task 14：`HeapMqttMessage.properties` 改为可 Jackson 往返的 `PublishProperties`，集群转发保留重复/有序 User Property、Correlation Data 与 Expiry；发送端剥离发布端 SID，接收端按绝对 deadline 回填剩余秒。提交 `99ddd02`、`645366f`。
- Task 15：集群扩散从拦截器前移到 ACL/协议校验与 QoS2 配额校验之后的成功分支，避免本地拒绝的消息仍跨节点投递；QoS2 先缓存成功再写保留并触发 `onPublish`。提交 `88ea2ee`、`c1aca0f`。
- Task 16：主动 DISCONNECT（协议错误、QoS 不支持、Receive Maximum、decode、Topic Alias、takeover）与 SUBACK 拒绝码 `0x87` 接入 `ReasonProperties`；SUBACK 受 RPI 抑制，DISCONNECT 不受。提交 `284aaea`。
- Task 17：全量回归与基准复核、README/设计/路线图同步，提交信息 `docs(v5): Phase D 终审修复验收完成`。

## 自审记录

- **Spec coverage:** §4 数据模型 → Task 1/2/3；§5 Message Expiry → Task 4/5；§6 Reason Code/诊断 → Task 6/7/8/9/10；§7 Request/Response → Task 10/11；§8 配置 → Task 6/10；§10 测试 → Task 12/13。
- **Placeholder scan:** 无 `TBD`/`TODO`/占位测试；所有新增类与关键方法均给出完整代码。
- **Type consistency:** `PublishProperties.expiryAtMillis()`、`withExpiryAt`、`withSubscriptionIdentifiers`、`Qos2CacheEntry`、`ReasonProperties.build/buildAlways` 在后续任务中名称一致；`SessionMessage`/`RetainMessage` 的旧字段 `userProperties`/`subscriptionIdentifiers` 保留并在 Task 2 中适配。
