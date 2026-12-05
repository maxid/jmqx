# jmqx MQTT v5 Phase C（订阅选项与重叠订阅合并）实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 实现 MQTT 5 订阅选项（No Local / RAP / Retain Handling）、Subscription Identifier、重叠订阅合并与 CONNACK 能力宣告，v3 兼容。

**Architecture:** 会话级 `Map<filter, Subscription>` 成为订阅选项的唯一事实源；`TopicRegistry` 继续只做 filter/session 索引。新增 `SubscriptionDelivery` 统一计算每会话合并后的投递计划（No Local、max QoS、RAP 任一、ID 并集），供 PUBLISH、PUBREL、Will、定向投递与离线队列复用。

**Tech Stack:** Java 17、Netty 4.1.119.Final、Reactor Netty 1.2.4、Maven、JUnit 5。

**设计文档:** `docs/superpowers/specs/2026-12-05-jmqx-mqtt5-phase-c-subscription-options-design.md`

**基线:** 分支 `dev`，HEAD `ae696e9`（Phase C 设计文档提交）；代码基线 `f0364ef`。

---

## 文件结构

- 新增 `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/Subscription.java`
- 新增 `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SubscriptionDelivery.java`
- 修改 `MqttSession`、`SubscribeTopic`、`FixedTopicFilter`、`TreeTopicFilter`、`DefaultTopicRegistry`、`SubscribeProcessor`、`UnsubscribeProcessor`、`DefaultSessionManager`、`ServerCapabilities`、`MessageUtils`、`RetainMessage`、`PublishProcessor`、`CommonProcessor`
- 测试新增 `SubscriptionTest`、`SubscribeOptionsTest`、`SubscriptionRetainHandlingTest`、`SubscriptionDeliveryTest`、`Mqtt5SubscriptionOptionsTest`（网络）
- 测试修改 `SubscribeProcessorTest`、`DefaultSessionManagerTest`、`ServerCapabilitiesTest`、`MqttMessageBuilderTest`、`PublishProcessorTest` 等受签名/状态影响处

---

## Task 1: `Subscription` 值对象

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/Subscription.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/topic/SubscriptionTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.topic;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriptionTest {

    @Test
    void storesOptionsAndIdentifier() {
        Subscription subscription = new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, true, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS, 7);

        assertEquals("a/b", subscription.getTopicFilter());
        assertEquals(MqttQoS.AT_LEAST_ONCE, subscription.getGrantedQos());
        assertTrue(subscription.isNoLocal());
        assertTrue(subscription.isRetainAsPublished());
        assertEquals(MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS,
                subscription.getRetainHandling());
        assertEquals(7, subscription.getSubscriptionIdentifier());
    }

    @Test
    void withGrantedQosKeepsOtherOptions() {
        Subscription subscription = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, true, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE, 7);

        Subscription downgraded = subscription.withGrantedQos(MqttQoS.AT_LEAST_ONCE);

        assertEquals(MqttQoS.AT_LEAST_ONCE, downgraded.getGrantedQos());
        assertTrue(downgraded.isNoLocal());
        assertTrue(downgraded.isRetainAsPublished());
        assertEquals(MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE,
                downgraded.getRetainHandling());
        assertEquals(7, downgraded.getSubscriptionIdentifier());
    }

    @Test
    void equalityIsByTopicFilterOnly() {
        Subscription first = new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription second = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, true, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE, 9);

        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());
        assertFalse(first.equals(new Subscription("a/c", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null)));
    }
}
```

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=SubscriptionTest test`
Expected: 编译失败，`Subscription` 不存在。

- [x] **Step 3: 实现**

```java
package plus.jmqx.broker.mqtt.topic;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import lombok.Getter;

import java.util.Objects;

/**
 * MQTT 5 会话订阅（filter 唯一，重订阅整体替换）
 *
 * @author maxid
 * @since 2026/12/5
 */
@Getter
public final class Subscription {

    private final String topicFilter;
    private final MqttQoS grantedQos;
    private final boolean noLocal;
    private final boolean retainAsPublished;
    private final MqttSubscriptionOption.RetainedHandlingPolicy retainHandling;
    private final Integer subscriptionIdentifier;

    public Subscription(String topicFilter,
                        MqttQoS grantedQos,
                        boolean noLocal,
                        boolean retainAsPublished,
                        MqttSubscriptionOption.RetainedHandlingPolicy retainHandling,
                        Integer subscriptionIdentifier) {
        this.topicFilter = Objects.requireNonNull(topicFilter, "topicFilter");
        this.grantedQos = Objects.requireNonNull(grantedQos, "grantedQos");
        this.noLocal = noLocal;
        this.retainAsPublished = retainAsPublished;
        this.retainHandling = Objects.requireNonNull(retainHandling, "retainHandling");
        this.subscriptionIdentifier = subscriptionIdentifier;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Subscription that)) {
            return false;
        }
        return topicFilter.equals(that.topicFilter);
    }

    /**
     * 复制订阅并替换授予 QoS
     *
     * @param qos 新授予 QoS
     * @return 新订阅
     */
    public Subscription withGrantedQos(MqttQoS qos) {
        return new Subscription(topicFilter, qos, noLocal, retainAsPublished,
                retainHandling, subscriptionIdentifier);
    }

    @Override
    public int hashCode() {
        return topicFilter.hashCode();
    }

    @Override
    public String toString() {
        return "Subscription{topicFilter='" + topicFilter + "', qos=" + grantedQos
                + ", noLocal=" + noLocal + ", rap=" + retainAsPublished
                + ", rh=" + retainHandling + ", id=" + subscriptionIdentifier + '}';
    }
}
```

- [x] **Step 4: 运行通过**

Run: `mvn -pl jmqx-broker -Dtest=SubscriptionTest test`
Expected: `Tests run: 3, Failures: 0, Errors: 0`。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/Subscription.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/topic/SubscriptionTest.java
git commit -m "feat(v5): 新增会话订阅值对象"
```

---

## Task 2: 会话订阅索引迁移

把 `MqttSession.topics: Set<SubscribeTopic>` 替换为 `Map<String, Subscription>`，并让 registry 不再通过 `linkSubscribe` 隐式维护会话状态。

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/SubscribeTopic.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/impl/FixedTopicFilter.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/impl/TreeTopicFilter.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/impl/DefaultTopicRegistry.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/MqttSessionSubscriptionIndexTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`

- [x] **Step 1: 写失败测试**

新建 `MqttSessionSubscriptionIndexTest`：

```java
package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class MqttSessionSubscriptionIndexTest {

    @Test
    void putReplacesByFilterAndRemoves() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        Subscription first = new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 1);
        Subscription second = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, true, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE, 2);

        assertNull(session.putSubscription(first));
        assertSame(first, session.putSubscription(second));
        assertEquals(1, session.subscriptionCount());
        assertEquals(Set.of("a/b"), session.subscriptionFilters());
        assertSame(second, session.getSubscription("a/b"));

        assertSame(second, session.removeSubscription("a/b"));
        assertEquals(0, session.subscriptionCount());
    }
}
```

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttSessionSubscriptionIndexTest test`
Expected: 编译失败，`putSubscription` / `subscriptionCount` / `subscriptionFilters` 不存在。

- [x] **Step 3: 修改 `MqttSession`**

删除：

```java
    private volatile Set<SubscribeTopic> topics;
```

增加（放在字段区，注意类级 `@Getter`，需用 `@Getter(AccessLevel.NONE)` 隐藏原始 Map）：

```java
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    private final Map<String, Subscription> subscriptions = new ConcurrentHashMap<>();
```

类末尾增加：

```java
    /**
     * 获取指定 filter 的订阅
     *
     * @param topicFilter 主题过滤器
     * @return 订阅；不存在返回 null
     */
    public Subscription getSubscription(String topicFilter) {
        return subscriptions.get(topicFilter);
    }

    /**
     * 写入/替换订阅
     *
     * @param subscription 订阅
     * @return 旧订阅；不存在返回 null
     */
    public Subscription putSubscription(Subscription subscription) {
        return subscriptions.put(subscription.getTopicFilter(), subscription);
    }

    /**
     * 移除订阅
     *
     * @param topicFilter 主题过滤器
     * @return 被移除的订阅；不存在返回 null
     */
    public Subscription removeSubscription(String topicFilter) {
        return subscriptions.remove(topicFilter);
    }

    /**
     * 订阅数量
     *
     * @return 数量
     */
    public int subscriptionCount() {
        return subscriptions.size();
    }

    /**
     * 当前全部 filter 快照
     *
     * @return filter 集合
     */
    public Set<String> subscriptionFilters() {
        return Set.copyOf(subscriptions.keySet());
    }

    /**
     * 清空订阅索引
     */
    public void clearSubscriptions() {
        subscriptions.clear();
    }
```

修改 `close()`：删除

```java
        if (!this.sessionPersistent && this.topics != null) {
            this.topics.clear();
        }
```

非持久会话的订阅与 registry 清理由 `destroyInternal` 统一完成。

补充 import：`lombok.AccessLevel`、`plus.jmqx.broker.mqtt.topic.Subscription`、`java.util.Map`（`ConcurrentHashMap` 已存在）。

- [x] **Step 4: 删除 `SubscribeTopic.link/unLink` 并更新过滤器**

在 `SubscribeTopic` 中删除 `linkSubscribe()` 与 `unLinkSubscribe()` 两个方法。

`FixedTopicFilter.addSubscribeTopic` 删除 `subscribeTopic.linkSubscribe();`；`removeSubscribeTopic` 删除 `subscribeTopic.unLinkSubscribe();`。

`TreeTopicFilter.addSubscribeTopic` 删除 `subscribeTopic.linkSubscribe();`；`removeSubscribeTopic` 删除 `subscribeTopic.unLinkSubscribe();`。

- [x] **Step 5: 更新 `DefaultTopicRegistry.clear`**

```java
    @Override
    public void clear(MqttSession mqttChannel) {
        mqttChannel.subscriptionFilters().forEach(filter ->
                removeSubscribeTopic(new SubscribeTopic(filter, MqttQoS.AT_MOST_ONCE, mqttChannel)));
    }
```

删除旧的 `Set<SubscribeTopic> topics = mqttChannel.getTopics();` 及日志中的 topics 变量（保留 debug 日志可改为 filter 数）。

- [x] **Step 6: 更新 `SubscribeProcessor`（临时默认选项）**

`process` 中：

```java
        int existingTopicCount = session.subscriptionCount();
```

`applySubscribeResult` 在注册 registry 后增加：

```java
        for (SubscribeTopic topic : topics) {
            session.putSubscription(new Subscription(topic.getTopicFilter(), topic.getQoS(), false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        }
```

import `io.netty.handler.codec.mqtt.MqttSubscriptionOption` 与 `plus.jmqx.broker.mqtt.topic.Subscription`。

- [x] **Step 7: 更新 `UnsubscribeProcessor`**

每个 filter 移除 registry 后增加：

```java
                    session.removeSubscription(topic.getTopicFilter());
```

- [x] **Step 8: 更新 `DefaultSessionManager.destroyInternal`**

把：

```java
        Set<SubscribeTopic> topics = session.getTopics();
        Set<String> topicFilters = topics == null ? Set.of() : topics.stream()
                .map(SubscribeTopic::getTopicFilter)
                .collect(Collectors.toSet());
        if (topics != null) {
            topicRegistry.clear(session);
            topics.clear();
        }
```

替换为：

```java
        Set<String> topicFilters = session.subscriptionFilters();
        topicRegistry.clear(session);
        session.clearSubscriptions();
```

- [x] **Step 9: 更新既有测试**

`DefaultSessionManagerTest` 中两处：

```java
session.getTopics().add(new plus.jmqx.broker.mqtt.topic.SubscribeTopic(...));
```

改为：

```java
session.putSubscription(new plus.jmqx.broker.mqtt.topic.Subscription(
        "t/1", io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, false, false,
        io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
```

`session.getTopics().size()` 改为 `session.subscriptionCount()`。

运行 `grep -rn "getTopics()" jmqx-broker/src` 必须为空。

- [x] **Step 10: 运行测试**

Run: `mvn -pl jmqx-broker test`
Expected: 全部通过（若其他测试引用 `getTopics` 需按同一语义迁移）。

- [x] **Step 11: 提交**

```bash
git add jmqx-broker/src/main/java plus/jmqx-broker/src/test/java
git commit -m "refactor(v5): 会话订阅索引替代 topics 集合"
```

---

## Task 3: SUBSCRIBE 选项、Subscription Identifier 与替换语义

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessorTest.java`

- [x] **Step 1: 写失败测试**

在 `SubscribeProcessorTest` 追加：

```java
    @Test
    void parseSubscriptionIdentifierAcceptsSingleValidValue() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 42));
        MqttSubscribeMessage message = subscribeMessage(properties);

        SubscribeProcessor.ParsedIdentifier parsed = SubscribeProcessor.parseSubscriptionIdentifier(
                message, MqttVersion.MQTT_5.protocolLevel());

        assertTrue(parsed.valid());
        assertEquals(42, parsed.value());
    }

    @Test
    void parseSubscriptionIdentifierRejectsZeroAndMultiple() {
        MqttProperties zero = new MqttProperties();
        zero.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 0));
        assertFalse(SubscribeProcessor.parseSubscriptionIdentifier(
                subscribeMessage(zero), MqttVersion.MQTT_5.protocolLevel()).valid());

        MqttProperties multiple = new MqttProperties();
        multiple.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 1));
        multiple.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 2));
        assertFalse(SubscribeProcessor.parseSubscriptionIdentifier(
                subscribeMessage(multiple), MqttVersion.MQTT_5.protocolLevel()).valid());
    }

    @Test
    void evaluateSubscriptionsStoresOptionsIdentifierAndExistingFlag() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.putSubscription(new Subscription("old/filter", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        AclManager aclManager = (s, t, a) -> true;
        MqttSubscriptionOption option = new MqttSubscriptionOption(MqttQoS.EXACTLY_ONCE,
                true, true, MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS);
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("new/filter", option),
                new MqttTopicSubscription("old/filter", option));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, session.subscriptionCount(),
                Set.of("old/filter"), -121, 2, 42);

        assertEquals(List.of(2, 2), result.reasonCodes());
        assertEquals(2, result.granted().size());
        SubscribeProcessor.GrantedSubscription added = result.granted().get(0);
        assertFalse(added.existed());
        assertEquals(42, added.subscription().getSubscriptionIdentifier());
        assertTrue(added.subscription().isNoLocal());
        assertTrue(added.subscription().isRetainAsPublished());
        assertTrue(result.granted().get(1).existed());
    }

    private static MqttSubscribeMessage subscribeMessage(MqttProperties properties) {
        return new MqttSubscribeMessage(
                new MqttFixedHeader(MqttMessageType.SUBSCRIBE, false, MqttQoS.AT_LEAST_ONCE, false, 0),
                new MqttMessageIdAndPropertiesVariableHeader(1, properties),
                new MqttSubscribePayload(List.of(new MqttTopicSubscription("a/b", MqttQoS.AT_MOST_ONCE))));
    }
```

补充 import：`MqttFixedHeader`、`MqttMessageType`、`MqttMessageIdAndPropertiesVariableHeader`、`MqttProperties`、`MqttSubscribeMessage`、`MqttSubscribePayload`、`MqttSubscriptionOption`、`MqttVersion`、`Subscription`、`Set`、`assertFalse`。

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=SubscribeProcessorTest test`
Expected: 编译失败，`ParsedIdentifier` / `GrantedSubscription` / 新 `evaluateSubscriptions` 不存在。

- [x] **Step 3: 实现 identifier 解析**

在 `SubscribeProcessor` 增加：

```java
    static final int MAX_SUBSCRIPTION_IDENTIFIER = 268_435_455;

    record ParsedIdentifier(Integer value, boolean valid) {
    }

    static ParsedIdentifier parseSubscriptionIdentifier(MqttSubscribeMessage message, byte mqttVersion) {
        if (mqttVersion != MqttVersion.MQTT_5.protocolLevel()
                || !(message.variableHeader() instanceof MqttMessageIdAndPropertiesVariableHeader header)
                || header.properties() == null) {
            return new ParsedIdentifier(null, true);
        }
        List<? extends MqttProperties.MqttProperty<?>> identifiers = header.properties()
                .getProperties(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value());
        if (identifiers.size() > 1) {
            return new ParsedIdentifier(null, false);
        }
        if (identifiers.isEmpty()) {
            return new ParsedIdentifier(null, true);
        }
        int value = ((MqttProperties.IntegerProperty) identifiers.get(0)).value();
        return value >= 1 && value <= MAX_SUBSCRIPTION_IDENTIFIER
                ? new ParsedIdentifier(value, true) : new ParsedIdentifier(null, false);
    }
```

- [x] **Step 4: 在 `process` 中校验**

在取得 `session` 后（`process` 方法内、ACL 之前）：

```java
        byte mqttVersion = session.getProtocolVersion();
        ParsedIdentifier identifier = parseSubscriptionIdentifier(message, mqttVersion);
        if (!identifier.valid()) {
            MetricsManagerHolder.get().recordDroppedMessage("subscription_identifier_invalid");
            MqttConnection source = session.getMqttConnection();
            if (source != null) {
                source.closeWithDisconnect(MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue());
            }
            log.warn("invalid SUBSCRIBE subscription identifier from [{}]", session.getClientId());
            return;
        }
        Set<String> existingFilters = session.subscriptionFilters();
        // 使用 dispatcher 已栅栏化的 generation，避免在 apply 阶段重新基线化
        long expectedGeneration = wrapper.getGeneration();
```

import `io.netty.handler.codec.mqtt.MqttReasonCodes`、`java.util.Set`。

`process` 的 ACL 结果应用处改为：

```java
                applySubscribeResult(context, session, topicRegistry, messageRegistry, subscriptions,
                        messageId, expectedGeneration, aclResult);
```

- [x] **Step 5: 修改 `evaluateSubscriptions` 与结果类型**

把 `SubscribeAclResult` 改为：

```java
    record GrantedSubscription(SubscribeTopic topic, Subscription subscription, boolean existed) {
    }

    record SubscribeAclResult(List<GrantedSubscription> granted, List<Integer> reasonCodes) {
    }
```

`evaluateSubscriptions` 签名改为：

```java
    SubscribeAclResult evaluateSubscriptions(AclManager aclManager,
                                             MqttSession session,
                                             List<MqttTopicSubscription> subscriptions,
                                             int subscriptionLimit,
                                             int existingTopicCount,
                                             Set<String> existingFilters,
                                             int denyReasonCode,
                                             int maximumQos,
                                             Integer subscriptionIdentifier) {
```

循环体：

```java
        List<GrantedSubscription> grantedSubscriptions = new ArrayList<>();
        List<Integer> reasonCodes = new ArrayList<>(subscriptions.size());
        int addedCount = 0;
        for (MqttTopicSubscription subscription : subscriptions) {
            String filter = subscription.topicFilter();
            boolean existed = existingFilters.contains(filter);
            if (!existed && subscriptionLimit > 0 && existingTopicCount + addedCount >= subscriptionLimit) {
                log.warn("max subscriptions ({}) reached for [{}]", subscriptionLimit, session.getClientId());
                reasonCodes.add(denyReasonCode);
                continue;
            }
            int granted = grantedQos(subscription.qualityOfService().value(), maximumQos);
            SubscribeTopic topic = new SubscribeTopic(filter, MqttQoS.valueOf(granted), session);
            if (aclManager.check(session, filter, AclAction.SUBSCRIBE)) {
                MqttSubscriptionOption option = subscription.option();
                Subscription entry = new Subscription(filter, MqttQoS.valueOf(granted),
                        option.isNoLocal(), option.isRetainAsPublished(), option.retainHandling(),
                        subscriptionIdentifier);
                grantedSubscriptions.add(new GrantedSubscription(topic, entry, existed));
                if (!existed) {
                    addedCount++;
                }
                reasonCodes.add(granted);
            } else {
                reasonCodes.add(denyReasonCode);
            }
        }
        return new SubscribeAclResult(grantedSubscriptions, reasonCodes);
```

`emptyResult` 改为：

```java
    private static SubscribeAclResult emptyResult(int size, int denyReasonCode) {
        List<Integer> reasonCodes = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            reasonCodes.add(denyReasonCode);
        }
        return new SubscribeAclResult(List.of(), reasonCodes);
    }
```

`process` 调用处传入 `existingFilters`、`identifier.value()`。

- [x] **Step 6: 修改 `applySubscribeResult`**

```java
    private void applySubscribeResult(ReceiveContext<?> context,
                                      MqttSession session,
                                      TopicRegistry topicRegistry,
                                      MessageRegistry messageRegistry,
                                      List<MqttTopicSubscription> subscriptions,
                                      int messageId,
                                      long expectedGeneration,
                                      SubscribeAclResult result) {
        if (!canApplySubscribe(session, expectedGeneration)) {
            return;
        }
        List<GrantedSubscription> granted = result.granted();
        Map<String, Subscription> previous = new HashMap<>();
        if (!granted.isEmpty()) {
            for (GrantedSubscription entry : granted) {
                String filter = entry.topic().getTopicFilter();
                if (entry.existed()) {
                    topicRegistry.removeSubscribeTopic(new SubscribeTopic(filter, MqttQoS.AT_MOST_ONCE, session));
                }
                // 索引先写、registry 后写：保证 registry 永远是索引的子集
                previous.put(filter, session.putSubscription(entry.subscription()));
                topicRegistry.registrySubscribeTopic(entry.topic());
            }
            if (!canApplySubscribe(session, expectedGeneration)) {
                rollbackSubscribe(session, topicRegistry, granted, previous);
                return;
            }
            for (GrantedSubscription entry : granted) {
                if (!entry.existed()) {
                    clusterSubscribe(context, entry.topic().getTopicFilter());
                }
            }
            for (int i = 0; i < subscriptions.size(); i++) {
                if (i < result.reasonCodes().size()) {
                    int reasonCode = result.reasonCodes().get(i);
                    if (isGrantedReasonCode(reasonCode)) {
                        loadRetainMessage(messageRegistry, session, subscriptions.get(i),
                                MqttQoS.valueOf(reasonCode));
                    }
                }
            }
        }
        session.write(MqttMessageBuilder.subAckMessage(messageId, result.reasonCodes()), false);
    }

    static void rollbackSubscribe(MqttSession session, TopicRegistry topicRegistry,
                                  List<GrantedSubscription> granted,
                                  Map<String, Subscription> previous) {
        boolean destroyed = session.getStatus() == SessionStatus.DESTROYED;
        for (GrantedSubscription entry : granted) {
            String filter = entry.topic().getTopicFilter();
            Subscription old = previous.get(filter);
            if (!destroyed && old != null) {
                topicRegistry.removeSubscribeTopic(entry.topic());
                topicRegistry.registrySubscribeTopic(
                        new SubscribeTopic(filter, old.getGrantedQos(), session));
                session.putSubscription(old);
                continue;
            }
            topicRegistry.removeSubscribeTopic(entry.topic());
            session.removeSubscription(filter);
        }
    }
```

补充 import：`java.util.HashMap`、`java.util.Map`、`plus.jmqx.broker.mqtt.channel.SessionStatus`。

删除 Task 2 遗留的 `rollbackSubscribe(MqttSession, TopicRegistry, Set<SubscribeTopic>, Map)` 重载（本任务的新重载取代它），避免死代码。

`clusterSubscribe` 改为单 filter 版本：

```java
    private void clusterSubscribe(ReceiveContext<?> context, String topicFilter) {
        ClusterRegistry registry = context.getClusterRegistry();
        if (registry == null) {
            return;
        }
        MqttConfiguration.ClusterConfig config = context.getConfiguration().getClusterConfig();
        if (config == null || !config.isEnabled()) {
            return;
        }
        SubscribeTopicMessage stm = new SubscribeTopicMessage(config.getClusterId(), topicFilter, true);
        SchedulerTasks.subscribeOnCluster(contextHolder(),
                        registry.spreadPublishMessage(new ClusterMessage(stm, ClusterMessage.ClusterEvent.SUBSCRIBE)))
                .subscribe();
    }
```

- [x] **Step 7: 更新既有测试中的结果访问**

`SubscribeProcessorTest` 中原 `result.topics()` 改为 `result.granted()`：数量断言用 `result.granted().size()`，取 filter 用 `result.granted().get(0).topic().getTopicFilter()`，QoS 用 `.topic().getQoS()`。删除旧断言中对 `Set` 的依赖。

- [x] **Step 8: 运行测试**

Run: `mvn -pl jmqx-broker test`
Expected: 全绿。

- [x] **Step 9: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessorTest.java
git commit -m "feat(v5): SUBSCRIBE 选项、订阅标识符与重订阅替换"
```

---

## Task 4: CONNACK 宣告 Wildcard 与 Subscription Identifier Available

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ServerCapabilities.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ServerCapabilitiesTest.java`

- [x] **Step 1: 写失败测试**

在 `ServerCapabilitiesTest` 追加：

```java
    @Test
    void connAckAdvertisesWildcardAndSubscriptionIdentifier() {
        MqttProperties properties = ServerCapabilities.defaults().toConnackProperties();
        assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.WILDCARD_SUBSCRIPTION_AVAILABLE.value())).value());
        assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER_AVAILABLE.value())).value());
    }
```

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ServerCapabilitiesTest test`
Expected: 断言失败（属性缺失，NPE）。

- [x] **Step 3: 修改 record 与属性输出**

在 `ServerCapabilities` 的 record 组件末尾追加：

```java
        boolean wildcardSubscriptionAvailable,
        boolean subscriptionIdentifierAvailable) {
```

增加 7 参数便捷构造器（保持既有调用不变）：

```java
    public ServerCapabilities(int maximumPacketSize, int receiveMaximum, int maximumQos,
                              int topicAliasMaximum, Long serverKeepAliveSeconds,
                              boolean retainAvailable, boolean sharedSubscriptionAvailable) {
        this(maximumPacketSize, receiveMaximum, maximumQos, topicAliasMaximum,
                serverKeepAliveSeconds, retainAvailable, sharedSubscriptionAvailable, true, true);
    }
```

`DEFAULTS` 与 `from` 改为 9 参数（末尾 `true, true`）。

`toConnackProperties` 增加：

```java
        properties.add(integer(MqttProperties.MqttPropertyType.WILDCARD_SUBSCRIPTION_AVAILABLE,
                wildcardSubscriptionAvailable ? 1 : 0));
        properties.add(integer(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER_AVAILABLE,
                subscriptionIdentifierAvailable ? 1 : 0));
```

- [x] **Step 4: 运行测试**

Run: `mvn -pl jmqx-broker test`
Expected: 全绿；若有测试对 CONNACK 属性数量做精确断言，补充两项。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ServerCapabilities.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ServerCapabilitiesTest.java
git commit -m "feat(v5): CONNACK 宣告通配符与订阅标识符能力"
```

---

## Task 5: Retain Handling 与保留消息合并

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/RetainMessage.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeRetainHandlingTest.java`

- [x] **Step 1: 写失败测试**

新建 `SubscribeRetainHandlingTest`：

```java
package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscribeRetainHandlingTest {

    @Test
    void retainHandlingZeroAlwaysSends() {
        assertTrue(SubscribeProcessor.shouldSendRetained(
                subscription(MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), true));
        assertTrue(SubscribeProcessor.shouldSendRetained(
                subscription(MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), false));
    }

    @Test
    void retainHandlingOneSendsOnlyWhenNew() {
        Subscription subscription = subscription(
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS);
        assertTrue(SubscribeProcessor.shouldSendRetained(subscription, false));
        assertEquals(false, SubscribeProcessor.shouldSendRetained(subscription, true));
    }

    @Test
    void retainHandlingTwoNeverSends() {
        Subscription subscription = subscription(
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE);
        assertEquals(false, SubscribeProcessor.shouldSendRetained(subscription, false));
        assertEquals(false, SubscribeProcessor.shouldSendRetained(subscription, true));
    }

    @Test
    void planRetainedMergesQosAndIdentifiersPerTopic() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        registry.saveRetainMessage(RetainMessage.builder()
                .topic("a/b").qos(1).body(new byte[]{1}).retain(true).userProperties("{}").build());
        MqttSession session = MqttConnection.init(null, null).currentSession();
        List<SubscribeProcessor.GrantedSubscription> granted = List.of(
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/#", MqttQoS.AT_MOST_ONCE, session),
                        new Subscription("a/#", MqttQoS.AT_MOST_ONCE, false, false,
                                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 1), true),
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.AT_LEAST_ONCE, session),
                        new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 2), true));

        List<SubscribeProcessor.RetainedDelivery> deliveries = SubscribeProcessor.planRetained(
                registry, granted, Set.of("a/#", "a/b"));

        assertEquals(1, deliveries.size());
        assertEquals("a/b", deliveries.get(0).topic());
        assertEquals(MqttQoS.AT_LEAST_ONCE, deliveries.get(0).qos());
        assertEquals(Set.of(1, 2), deliveries.get(0).identifiers());
    }

    @Test
    void planRetainedSkipsExistingFilterForRetainHandlingOne() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        registry.saveRetainMessage(RetainMessage.builder()
                .topic("a/b").qos(1).body(new byte[]{1}).retain(true).userProperties("{}").build());
        MqttSession session = MqttConnection.init(null, null).currentSession();
        List<SubscribeProcessor.GrantedSubscription> granted = List.of(
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.AT_LEAST_ONCE, session),
                        new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS, null),
                        false));

        assertTrue(SubscribeProcessor.planRetained(registry, granted, Set.of()).isEmpty());
    }

    private static Subscription subscription(MqttSubscriptionOption.RetainedHandlingPolicy policy) {
        return new Subscription("a/#", MqttQoS.AT_LEAST_ONCE, false, false, policy, 3);
    }
}
```

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=SubscribeRetainHandlingTest test`
Expected: `shouldSendRetained` 不存在。

- [x] **Step 3: 实现 `shouldSendRetained` 与保留计划**

在 `SubscribeProcessor` 增加：

```java
    static boolean shouldSendRetained(Subscription subscription, boolean existedBefore) {
        return switch (subscription.getRetainHandling()) {
            case SEND_AT_SUBSCRIBE -> true;
            case SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS -> !existedBefore;
            case DONT_SEND_AT_SUBSCRIBE -> false;
        };
    }

    record RetainedDelivery(String topic, MqttQoS qos, Set<Integer> identifiers, RetainMessage message) {
    }

    static List<RetainedDelivery> planRetained(MessageRegistry messageRegistry,
                                               List<GrantedSubscription> granted,
                                               Set<String> newFilters) {
        Map<String, Integer> maxGranted = new LinkedHashMap<>();
        Map<String, Set<Integer>> identifiers = new LinkedHashMap<>();
        Map<String, RetainMessage> messages = new LinkedHashMap<>();
        for (GrantedSubscription entry : granted) {
            String filter = entry.topic().getTopicFilter();
            if (!shouldSendRetained(entry.subscription(), !newFilters.contains(filter))) {
                continue;
            }
            for (RetainMessage message : messageRegistry.getRetainMessage(filter)) {
                String topic = message.getTopic();
                maxGranted.merge(topic, entry.subscription().getGrantedQos().value(), Math::max);
                messages.put(topic, message);
                Integer identifier = entry.subscription().getSubscriptionIdentifier();
                if (identifier != null) {
                    identifiers.computeIfAbsent(topic, t -> new LinkedHashSet<>()).add(identifier);
                }
            }
        }
        List<RetainedDelivery> deliveries = new ArrayList<>(maxGranted.size());
        for (Map.Entry<String, Integer> entry : maxGranted.entrySet()) {
            RetainMessage message = messages.get(entry.getKey());
            int qos = Math.min(entry.getValue(), message.getQos());
            deliveries.add(new RetainedDelivery(entry.getKey(), MqttQoS.valueOf(qos),
                    identifiers.getOrDefault(entry.getKey(), Set.of()), message));
        }
        return deliveries;
    }
```

- [x] **Step 4: 替换 `applySubscribeResult` 的保留下发**

删除对 `loadRetainMessage` 的按订阅循环，改为（`newFilters` 为 apply 阶段实际新增的 filter 集合，用于 RH=1 判定）：

```java
            List<RetainedDelivery> retained = planRetained(messageRegistry, granted, newFilters);
            for (RetainedDelivery delivery : retained) {
                MqttProperties extras = subscriptionIdentifiers(session, delivery.identifiers());
                MqttPublishMessage publish = delivery.message().toPublishMessage(
                        session, delivery.qos().value(), extras);
                session.write(publish, delivery.qos().value() > 0);
            }
```

删除 `loadRetainMessage` 方法以避免死代码。为避免跨任务依赖，本任务先在 `SubscribeProcessor` 内实现标识符属性构造：

```java
    private static MqttProperties subscriptionIdentifiers(MqttSession session, Set<Integer> identifiers) {
        MqttProperties properties = new MqttProperties();
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            for (Integer identifier : identifiers) {
                properties.add(new MqttProperties.IntegerProperty(
                        MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), identifier));
            }
        }
        return properties;
    }
```

- [x] **Step 5: 扩展 `RetainMessage.toPublishMessage`**

新增重载：

```java
    public MqttPublishMessage toPublishMessage(MqttSession session, int topicQos,
                                               MqttProperties extraProperties) {
        MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(topicQos, this.qos));
        int packetId = deliveryQos.value() > 0 ? session.generateMessageId() : 0;
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], degrade retain msg to QoS0", session.getClientId());
            packetId = 0;
            deliveryQos = MqttQoS.AT_MOST_ONCE;
        }
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            MqttProperties properties = new MqttProperties();
            JacksonUtil.json2Map(userProperties, String.class, String.class)
                    .forEach((key, value) -> properties.add(new MqttProperties.UserProperty(key, value)));
            if (extraProperties != null) {
                extraProperties.listAll().forEach(properties::add);
            }
            return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body), properties);
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }
```

旧 2 参数方法委托新方法（`extraProperties = null`），保持既有测试与调用兼容。

- [x] **Step 6: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=SubscribeRetainHandlingTest,SubscribeProcessorTest,DefaultSessionManagerTest test`
Expected: 全绿。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/RetainMessage.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeRetainHandlingTest.java
git commit -m "feat(v5): Retain Handling 与保留消息合并"
```

---

## Task 6: `MessageUtils` 属性重载与 `SubscriptionDelivery`

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageUtils.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SubscriptionDelivery.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/SubscriptionDeliveryTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriptionDeliveryTest {

    @Test
    void mergesOverlappingSubscriptionsForOneSession() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("sub");
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.putSubscription(new Subscription("a/#", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 1));
        session.putSubscription(new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 2));
        Set<SubscribeTopic> matches = Set.of(
                new SubscribeTopic("a/#", MqttQoS.AT_MOST_ONCE, session),
                new SubscribeTopic("a/b", MqttQoS.AT_LEAST_ONCE, session));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE, 7,
                "a/b", Unpooled.wrappedBuffer(new byte[]{1}));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                matches, "other", source.fixedHeader().qosLevel(), true);
        MessageUtils.safeRelease(source);
        assertEquals(1, deliveries.size());
        SubscriptionDelivery.Delivery delivery = deliveries.get(0);
        assertEquals(MqttQoS.AT_LEAST_ONCE, delivery.qos());
        assertTrue(delivery.retain());
        assertEquals(Set.of(1, 2), delivery.identifiers());
    }

    @Test
    void noLocalSkipsPublisherAndStaleIndexIsIgnored() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("self");
        session.putSubscription(new Subscription("n/l", MqttQoS.AT_MOST_ONCE, true, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        Set<SubscribeTopic> matches = Set.of(new SubscribeTopic("n/l", MqttQoS.AT_MOST_ONCE, session),
                new SubscribeTopic("missing", MqttQoS.AT_MOST_ONCE, session));

        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                matches, "self", MqttQoS.AT_MOST_ONCE, false);
        assertTrue(deliveries.isEmpty());
    }
}
```

- [x] **Step 2: 运行确认失败**

Run: `mvn -pl jmqx-broker -Dtest=SubscriptionDeliveryTest test`
Expected: `SubscriptionDelivery` 不存在。

- [x] **Step 3: 扩展 `MessageUtils.wrapPublishMessage`**

新增：

```java
    public static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                        int messageId, byte protocolVersion,
                                                        boolean retain, MqttProperties extraProperties) {
        MqttPublishVariableHeader srcVariableHeader = message.variableHeader();
        MqttFixedHeader srcFixedHeader = message.fixedHeader();
        MqttFixedHeader fixedHeader = new MqttFixedHeader(srcFixedHeader.messageType(), false,
                mqttQoS, retain, srcFixedHeader.remainingLength());
        MqttProperties properties = MqttProperties.NO_PROPERTIES;
        if (MqttVersion.MQTT_5.protocolLevel() == protocolVersion) {
            properties = new MqttProperties();
            if (srcVariableHeader.properties() != null) {
                srcVariableHeader.properties().listAll().forEach(properties::add);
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

旧 4 参数方法改为委托：

```java
        return wrapPublishMessage(message, mqttQoS, messageId, protocolVersion, false, null);
```

- [x] **Step 4: 实现 `SubscriptionDelivery`**

```java
package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 按会话合并重叠订阅并生成投递计划
 *
 * @author maxid
 * @since 2026/12/5
 */
public final class SubscriptionDelivery {

    private SubscriptionDelivery() {
    }

    public record Delivery(MqttSession session, MqttQoS qos, boolean retain,
                           int packetId, MqttProperties properties, Set<Integer> identifiers) {
    }

    public static List<Delivery> plan(Set<SubscribeTopic> matches,
                                      String publisherClientId,
                                      MqttQoS publishQos,
                                      boolean publishRetain,
                                      MqttProperties sourceProperties) {
        Map<MqttSession, List<SubscribeTopic>> grouped = new LinkedHashMap<>();
        for (SubscribeTopic match : matches) {
            grouped.computeIfAbsent(match.getSession(), s -> new ArrayList<>()).add(match);
        }
        List<Delivery> deliveries = new ArrayList<>(grouped.size());
        for (Map.Entry<MqttSession, List<SubscribeTopic>> entry : grouped.entrySet()) {
            MqttSession session = entry.getKey();
            int maxGranted = -1;
            boolean anyRap = false;
            Set<Integer> identifiers = new LinkedHashSet<>();
            for (SubscribeTopic match : entry.getValue()) {
                Subscription subscription = session.getSubscription(match.getTopicFilter());
                if (subscription == null) {
                    continue;
                }
                if (subscription.isNoLocal() && publisherClientId != null
                        && publisherClientId.equals(session.getClientId())) {
                    continue;
                }
                maxGranted = Math.max(maxGranted, subscription.getGrantedQos().value());
                anyRap |= subscription.isRetainAsPublished();
                if (subscription.getSubscriptionIdentifier() != null) {
                    identifiers.add(subscription.getSubscriptionIdentifier());
                }
            }
            if (maxGranted < 0) {
                continue;
            }
            MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(publishQos.value(), maxGranted));
            int packetId = 0;
            // 离线会话由调用方以 packetId=0 入队；只有在线投递才需要占用报文标识
            if (deliveryQos.value() > 0 && session.getStatus() == SessionStatus.ONLINE) {
                packetId = session.generateMessageId();
                if (packetId < 0) {
                    continue;
                }
            }
            boolean retain = anyRap && publishRetain;
            MqttProperties properties = properties(session, sourceProperties, identifiers);
            deliveries.add(new Delivery(session, deliveryQos, retain, packetId, properties, identifiers));
        }
        return deliveries;
    }

    public static MqttProperties subscriptionIdentifiers(MqttSession session, Set<Integer> identifiers) {
        if (session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel() || identifiers.isEmpty()) {
            return MqttProperties.NO_PROPERTIES;
        }
        MqttProperties properties = new MqttProperties();
        for (Integer identifier : identifiers) {
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), identifier));
        }
        return properties;
    }

    private static MqttProperties properties(MqttSession session, MqttProperties source,
                                             Set<Integer> identifiers) {
        if (session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()) {
            return MqttProperties.NO_PROPERTIES;
        }
        MqttProperties properties = new MqttProperties();
        if (source != null) {
            source.listAll().forEach(properties::add);
        }
        identifiers.forEach(identifier -> properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), identifier)));
        return properties.isEmpty() ? MqttProperties.NO_PROPERTIES : properties;
    }
}
```

- [x] **Step 5: 替换 `SubscribeProcessor` 的本地标识符构造**

把 Task 5 引入的调用：

```java
                MqttProperties extras = subscriptionIdentifiers(session, delivery.identifiers());
```

改为：

```java
                MqttProperties extras = SubscriptionDelivery.subscriptionIdentifiers(
                        session, delivery.identifiers());
```

删除 `SubscribeProcessor` 中的私有方法 `subscriptionIdentifiers(...)`，补充 import
`plus.jmqx.broker.mqtt.message.SubscriptionDelivery`。

- [x] **Step 6: 运行测试**

Run: `mvn -pl jmqx-broker -Dtest=SubscriptionDeliveryTest,SubscribeRetainHandlingTest,SubscribeProcessorTest test`
Expected: 全部通过。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageUtils.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SubscriptionDelivery.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/SubscriptionDeliveryTest.java
git commit -m "feat(v5): 统一订阅投递计划与 PUBLISH 属性重载"
```

---

## Task 7: `PublishProcessor` QoS0/QoS1 与离线合并

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Regression: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java`（不改）

- [x] **Step 1: 确认基线测试**

Run: `mvn -pl jmqx-broker -Dtest=SubscriptionDeliveryTest,PublishProcessorTest test`
Expected: 全部通过（Task 6 的合并算法用例 + 既有 PUBLISH 行为）。

> 扇出接线（`PublishProcessor.send`）不新增单测：该方法依赖完整 `ReceiveContext`，其可观察行为由 Task 10 的网络用例
> `overlappingSubscriptionsMergeWithMaxQosAndIdentifiers`、`v3OverlapIsMergedWithoutProperties`、
> `qos2PubRelFanOutIsMerged` 覆盖；纯合并算法已由 `SubscriptionDeliveryTest` 覆盖。

- [x] **Step 2: 改造扇出方法**

将 `processAuthorized` 中的 `send(topics, message, messageRegistry)` 调用改为（集群转发消息没有本地发布者，传 null 以不触发 No Local）：

```java
                send(topics, Boolean.TRUE.equals(session.getIsCluster()) ? null : session.getClientId(),
                        message, messageRegistry);
```

定向投递调用改为：

```java
            send(clientId, Boolean.TRUE.equals(session.getIsCluster()) ? null : session.getClientId(),
                    message, context);
```

`send(Set<SubscribeTopic>, ...)` 替换为：

```java
    private void send(Set<SubscribeTopic> subscribeTopics, String publisherClientId,
                      MqttPublishMessage message, MessageRegistry messageRegistry) {
        if (subscribeTopics.isEmpty()) {
            return;
        }
        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                subscribeTopics, publisherClientId, message.fixedHeader().qosLevel(),
                message.fixedHeader().isRetain());
        for (SubscriptionDelivery.Delivery delivery : deliveries) {
            MqttSession target = delivery.session();
            if (target.getStatus() != SessionStatus.ONLINE) {
                MqttPublishMessage offline = MessageUtils.wrapPublishMessage(message, delivery.qos(), 0,
                        target.getProtocolVersion(), delivery.retain(), delivery.extraProperties());
                messageRegistry.saveSessionMessage(SessionMessage.of(target.getClientId(), offline));
                MessageUtils.safeRelease(offline);
                continue;
            }
            MqttPublishMessage publish = MessageUtils.wrapPublishMessage(message, delivery.qos(),
                    delivery.packetId(), target.getProtocolVersion(), delivery.retain(),
                    delivery.extraProperties());
            target.write(publish, delivery.qos().value() > 0);
        }
    }
```

删除 `filterOfflineSession` 方法（其语义已并入 plan/offline 分支）。

定向投递：

```java
    private void send(String clientId, String publisherClientId, MqttPublishMessage message,
                      ReceiveContext<?> context) {
        MqttSession session = context.getSessionRegistry().get(clientId);
        if (session == null || !session.active()) {
            return;
        }
        Set<SubscribeTopic> matches = context.getTopicRegistry()
                .getSubscribesByTopic(message.variableHeader().topicName(),
                        message.fixedHeader().qosLevel())
                .stream()
                .filter(t -> clientId.equals(t.getSession().getClientId()))
                .collect(Collectors.toSet());
        send(matches, publisherClientId, message, context.getMessageRegistry());
    }
```

补充 import：`plus.jmqx.broker.mqtt.message.SubscriptionDelivery`、`java.util.stream.Collectors`。

同时把 `processAuthorized` 的 QoS2 缓存改为保留源消息的 RETAIN 标志（否则 PUBREL 扇出时 RAP 永远看到 false）：

```java
                if (!session.cacheQos2Msg(header.packetId(), MessageUtils.wrapPublishMessage(
                        message, qos, 0, session.getProtocolVersion(),
                        message.fixedHeader().isRetain(), null))) {
```

- [x] **Step 3: 运行测试**

Run: `mvn -pl jmqx-broker test`
Expected: 全绿（既有 `PublishProcessorTest` 的 ACL/降级断言不应依赖重复下发）。

- [x] **Step 4: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java
git commit -m "feat(v5): PUBLISH 扇出合并重叠订阅"
```

---

## Task 8: `CommonProcessor` PUBREL 合并

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`
- Regression: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PubRecTest.java`（不改）

- [x] **Step 1: 确认基线测试**

Run: `mvn -pl jmqx-broker -Dtest=PubRecTest test`
Expected: 现有 QoS2 PUBREC/PUBREL/PUBCOMP 路径全绿。

> PUBREL 扇出接线由 Task 10 的 `qos2PubRelFanOutIsMerged` 网络用例闭环（发布端 QoS2 → PUBREC → PUBREL → PUBCOMP，
> 订阅端只收到一条合并后的 QoS2 PUBLISH）。

- [x] **Step 2: 替换 PUBREL 扇出代码**

将 `case PUBREL:` 中 `subscribeTopics.stream()...forEach` 段替换为：

```java
                        List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                                subscribeTopics,
                                Boolean.TRUE.equals(session.getIsCluster()) ? null : session.getClientId(),
                                pmsg.fixedHeader().qosLevel(),
                                pmsg.fixedHeader().isRetain());
                        for (SubscriptionDelivery.Delivery delivery : deliveries) {
                            MqttSession target = delivery.session();
                            if (target.getStatus() != SessionStatus.ONLINE) {
                                MqttPublishMessage offline = MessageUtils.wrapPublishMessage(pmsg,
                                        delivery.qos(), 0, target.getProtocolVersion(), delivery.retain(),
                                        delivery.extraProperties());
                                messageRegistry.saveSessionMessage(SessionMessage.of(target.getClientId(), offline));
                                MessageUtils.safeRelease(offline);
                                continue;
                            }
                            target.write(MessageUtils.wrapPublishMessage(pmsg, delivery.qos(), delivery.packetId(),
                                    target.getProtocolVersion(), delivery.retain(), delivery.extraProperties()),
                                    delivery.qos().value() > 0);
                        }
```

删除对该路径 `filterOfflineSession` 的调用（方法保留给其他路径时再议；若已无引用则删除）。补充 import `SubscriptionDelivery`、`SessionMessage`、`SessionStatus`、`MqttPublishMessage`、`MessageUtils`（按实际缺失添加）。

- [x] **Step 3: 运行测试**

Run: `mvn -pl jmqx-broker test`
Expected: 全绿（含 `PubRecTest`）。

- [x] **Step 4: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java
git commit -m "feat(v5): QoS2 PUBREL 扇出合并重叠订阅"
```

---

## Task 9: Will 与定向投递接入合并

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`

- [x] **Step 1: 改造 `publishWill`**

构造一次源消息，走 `SubscriptionDelivery.plan`：

```java
    private void publishWill(MqttSession session) {
        MqttSession.Will will = session.getWill();
        if (will == null || will.getWillTopic() == null) {
            return;
        }
        MqttQoS willQoS = will.getMqttQoS() == null ? MqttQoS.AT_MOST_ONCE : will.getMqttQoS();
        Set<SubscribeTopic> targets = topicRegistry.getSubscribesByTopic(will.getWillTopic(), willQoS);
        if (targets.isEmpty()) {
            log.debug("no subscribers for will topic [{}], skip", will.getWillTopic());
            return;
        }
        byte[] payload = will.getWillMessage() == null ? new byte[0] : will.getWillMessage();
        MqttProperties sourceProperties = new MqttProperties();
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            sourceProperties = willProperties(will);
        }
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, willQoS, will.isRetain(),
                0, will.getWillTopic(), Unpooled.wrappedBuffer(payload), sourceProperties);
        try {
            List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                    targets, session.getClientId(), willQoS, will.isRetain());
            for (SubscriptionDelivery.Delivery delivery : deliveries) {
                MqttSession subscriber = delivery.session();
                SessionStatus status = subscriber.getStatus();
                if (status == SessionStatus.DESTROYED || status != SessionStatus.ONLINE) {
                    continue;
                }
                // plan 时离线、随后恢复 ONLINE 的会话 packetId 为 0，需要补分配
                int packetId = delivery.packetId();
                if (delivery.qos().value() > 0 && packetId <= 0) {
                    packetId = subscriber.generateMessageId();
                    if (packetId < 0) {
                        continue;
                    }
                }
                MqttPublishMessage message = MessageUtils.wrapPublishMessage(source, delivery.qos(),
                        packetId, subscriber.getProtocolVersion(), delivery.retain(),
                        delivery.extraProperties());
                subscriber.write(message, delivery.qos().value() > 0);
            }
        } finally {
            MessageUtils.safeRelease(source);
        }
        MetricsManagerHolder.get().recordWillPublished();
    }
```

注意：`source` 的 payload 包装与 `wrapPublishMessage` 的 `copy()` 所有权；`source` 释放后 delivery 消息仍有效。补充 import
`plus.jmqx.broker.mqtt.message.SubscriptionDelivery` 与 `plus.jmqx.broker.mqtt.util.MessageUtils`。

- [x] **Step 2: 编译与测试**

Run: `mvn -pl jmqx-broker test`
Expected: 全绿（Will 相关既有测试在 `DefaultSessionManagerTest`）。

- [x] **Step 3: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java
git commit -m "feat(v5): Will 投递走订阅合并计划"
```

---

## Task 10: `RawMqttClient` 扩展与网络测试闭环

**Files:**
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SubscriptionOptionsTest.java`

- [x] **Step 1: 扩展 `RawMqttClient`**

把既有 4 参数 `publish(topic, payload, qos, properties)` 改为委托 5 参数重载，并新增以下方法：

```java
    public MqttSubAckMessage subscribeAndAwait(String topic, MqttSubscriptionOption option,
                                               MqttProperties properties) {
        int messageId = nextPacketId();
        MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
                .messageId(messageId)
                .addSubscription(topic, option)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
        writeAndFlush(subscribe);
        return awaitSubAck(topic, messageId);
    }

    private MqttSubAckMessage awaitSubAck(String topic, int messageId) {
        MqttSubAckMessage ack = (MqttSubAckMessage) awaitMessage(
                msg -> msg instanceof MqttSubAckMessage
                        && ((MqttSubAckMessage) msg).variableHeader().messageId() == messageId,
                Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("SUBACK timeout: " + topic);
        }
        if (ack.payload().grantedQoSLevels().size() != 1) {
            throw new IllegalStateException("SUBACK granted count mismatch for " + topic);
        }
        for (Integer granted : ack.payload().grantedQoSLevels()) {
            if (granted == null || granted >= 0x80) {
                throw new IllegalStateException("SUBACK failed for " + topic + ": " + granted);
            }
        }
        return ack;
    }

    public int publish(String topic, byte[] payload, MqttQoS qos, MqttProperties properties) {
        return publish(topic, payload, qos, properties, false);
    }

    public int publish(String topic, byte[] payload, MqttQoS qos, MqttProperties properties, boolean retain) {
        int messageId = qos == MqttQoS.AT_MOST_ONCE ? 0 : nextPacketId();
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, retain, 0);
        MqttPublishVariableHeader header = new MqttPublishVariableHeader(topic, messageId, properties);
        writeAndFlush(new MqttPublishMessage(fixed, header, Unpooled.wrappedBuffer(payload)));
        return messageId;
    }

    /**
     * 发布 QoS2 消息并完成 PUBREC → PUBREL → PUBCOMP 握手
     *
     * @param topic   主题
     * @param payload 负载
     * @return 报文标识
     */
    public int publishQos2AndAwaitComplete(String topic, String payload) {
        int messageId = publish(topic, payload.getBytes(StandardCharsets.UTF_8),
                MqttQoS.EXACTLY_ONCE, MqttProperties.NO_PROPERTIES);
        MqttMessage pubRec = awaitMessage(msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBREC
                        && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == messageId,
                Duration.ofSeconds(5));
        if (pubRec == null) {
            throw new IllegalStateException("PUBREC timeout: " + messageId);
        }
        MqttMessage pubRel = new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(messageId));
        writeAndFlush(pubRel);
        MqttMessage pubComp = awaitMessage(msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBCOMP
                        && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == messageId,
                Duration.ofSeconds(5));
        if (pubComp == null) {
            throw new IllegalStateException("PUBCOMP timeout: " + messageId);
        }
        return messageId;
    }
```

把既有 `subscribeAndAwait(String, MqttQoS)` 的 SUBACK 等待与校验改为调用 `awaitSubAck(topic, messageId)`。
补充 import：`MqttSubscriptionOption`、`MqttMessageIdVariableHeader`、`MqttMessage`（已存在则跳过）。

- [x] **Step 2: 写网络测试**

创建 `Mqtt5SubscriptionOptionsTest`（完整文件）：

```java
package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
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
import java.util.UUID;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.WILDCARD_SUBSCRIPTION_AVAILABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(90)
class Mqtt5SubscriptionOptionsTest {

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
        config.getClusterConfig().setNamespace("jmqx-v5-sub-options-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static MqttSubscriptionOption option(MqttQoS qos, boolean noLocal, boolean rap,
                                                 MqttSubscriptionOption.RetainedHandlingPolicy policy) {
        return new MqttSubscriptionOption(qos, noLocal, rap, policy);
    }

    private static MqttProperties identifier(int value) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER.value(), value));
        return properties;
    }

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        return ((MqttProperties.IntegerProperty) properties.getProperty(type.value())).value();
    }

    private static MqttSession findSession(MqttConfiguration config, String clientId) {
        ReceiveContext<?> context = NamespaceContextHolder.get(
                config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode()).getContext();
        return context == null ? null : context.getSessionRegistry().get(clientId);
    }

    private static void awaitStatus(MqttConfiguration config, String clientId, SessionStatus status) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            MqttSession session = findSession(config, clientId);
            if (session != null && session.getStatus() == status) {
                return;
            }
            sleep(10);
        }
        throw new AssertionError("session " + clientId + " not " + status);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static MqttPublishMessage receivePayload(RawMqttClient client, String payload) {
        MqttPublishMessage message = client.awaitPublishPayload(payload, TIMEOUT);
        assertNotNull(message, "missing publish payload: " + payload);
        return message;
    }

    @Test
    void overlappingSubscriptionsMergeWithMaxQosAndIdentifiers() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "opt-overlap", true, 0, null);
            subscriber.subscribeAndAwait("a/#", option(MqttQoS.AT_MOST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(1));
            subscriber.subscribeAndAwait("a/b", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(2));
            publisher.connect(MqttVersion.MQTT_5, "opt-pub", true, 0, null);
            publisher.publishAndAwaitAck("a/b", "one", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage received = receivePayload(subscriber, "one");
            try {
                assertEquals(MqttQoS.AT_LEAST_ONCE, received.fixedHeader().qosLevel());
                assertEquals(2, received.variableHeader().properties()
                        .getProperties(SUBSCRIPTION_IDENTIFIER.value()).size());
            } finally {
                ReferenceCountUtil.release(received);
            }
            assertNull(subscriber.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void noLocalSuppressesOwnPublish() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient self = new RawMqttClient(config.getPort());
             RawMqttClient other = new RawMqttClient(config.getPort())) {
            self.connect(MqttVersion.MQTT_5, "nl-self", true, 0, null);
            self.subscribeAndAwait("nl/topic", option(MqttQoS.AT_LEAST_ONCE, true, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            other.connect(MqttVersion.MQTT_5, "nl-other", true, 0, null);
            other.subscribeAndAwait("nl/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);

            self.publishAndAwaitAck("nl/topic", "self-msg", MqttQoS.AT_LEAST_ONCE);

            assertNull(self.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
            MqttPublishMessage received = receivePayload(other, "self-msg");
            ReferenceCountUtil.release(received);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void retainAsPublishedControlsRetainFlag() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient rap = new RawMqttClient(config.getPort());
             RawMqttClient noRap = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            rap.connect(MqttVersion.MQTT_5, "rap-on", true, 0, null);
            rap.subscribeAndAwait("rap/topic", option(MqttQoS.AT_LEAST_ONCE, false, true,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            noRap.connect(MqttVersion.MQTT_5, "rap-off", true, 0, null);
            noRap.subscribeAndAwait("rap/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "rap-pub", true, 0, null);

            int messageId = publisher.publish("rap/topic", "rap-msg".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, MqttProperties.NO_PROPERTIES, true);
            publisher.awaitPubAck(messageId);

            MqttPublishMessage withRetain = receivePayload(rap, "rap-msg");
            MqttPublishMessage withoutRetain = receivePayload(noRap, "rap-msg");
            try {
                assertTrue(withRetain.fixedHeader().isRetain());
                assertFalse(withoutRetain.fixedHeader().isRetain());
            } finally {
                ReferenceCountUtil.release(withRetain);
                ReferenceCountUtil.release(withoutRetain);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void retainHandlingControlsRetainedDelivery() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient rh0 = new RawMqttClient(config.getPort());
             RawMqttClient rh1 = new RawMqttClient(config.getPort());
             RawMqttClient rh2 = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "rh-pub", true, 0, null);
            int messageId = publisher.publish("rh/topic", "rh-msg".getBytes(StandardCharsets.UTF_8),
                    MqttQoS.AT_LEAST_ONCE, MqttProperties.NO_PROPERTIES, true);
            publisher.awaitPubAck(messageId);

            rh0.connect(MqttVersion.MQTT_5, "rh-0", true, 0, null);
            rh0.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            ReferenceCountUtil.release(receivePayload(rh0, "rh-msg"));
            rh0.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            ReferenceCountUtil.release(receivePayload(rh0, "rh-msg"));

            rh1.connect(MqttVersion.MQTT_5, "rh-1", true, 0, null);
            rh1.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS),
                    MqttProperties.NO_PROPERTIES);
            ReferenceCountUtil.release(receivePayload(rh1, "rh-msg"));
            rh1.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS),
                    MqttProperties.NO_PROPERTIES);
            assertNull(rh1.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));

            rh2.connect(MqttVersion.MQTT_5, "rh-2", true, 0, null);
            rh2.subscribeAndAwait("rh/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            assertNull(rh2.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void subscriptionIdentifierAppearsOnPublish() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "id-sub", true, 0, null);
            subscriber.subscribeAndAwait("id/topic", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(7));
            publisher.connect(MqttVersion.MQTT_5, "id-pub", true, 0, null);
            publisher.publishAndAwaitAck("id/topic", "id-msg", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage received = receivePayload(subscriber, "id-msg");
            try {
                assertEquals(7, intProperty(received.variableHeader().properties(), SUBSCRIPTION_IDENTIFIER));
            } finally {
                ReferenceCountUtil.release(received);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void connAckAdvertisesWildcardAndSubscriptionIdentifier() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "opt-connack", true, 0, null);
            MqttProperties properties = ack.variableHeader().properties();
            assertEquals(1, intProperty(properties, WILDCARD_SUBSCRIPTION_AVAILABLE));
            assertEquals(1, intProperty(properties, SUBSCRIPTION_IDENTIFIER_AVAILABLE));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void v3OverlapIsMergedWithoutProperties() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_3_1_1, "v3-sub", true, 0, null);
            subscriber.subscribeAndAwait("v3/#", MqttQoS.AT_MOST_ONCE);
            subscriber.subscribeAndAwait("v3/t", MqttQoS.AT_LEAST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "v3-pub", true, 0, null);
            publisher.publishAndAwaitAck("v3/t", "v3-msg", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage received = receivePayload(subscriber, "v3-msg");
            try {
                assertEquals(MqttQoS.AT_LEAST_ONCE, received.fixedHeader().qosLevel());
                assertTrue(received.variableHeader().properties() == null
                        || received.variableHeader().properties().listAll().isEmpty());
            } finally {
                ReferenceCountUtil.release(received);
            }
            assertNull(subscriber.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void offlineReconnectReceivesSingleMergedMessage() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient first = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "off-merge", true, 30, null);
            first.subscribeAndAwait("off/#", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(1));
            first.subscribeAndAwait("off/t", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), identifier(2));
            first.close();
            awaitStatus(config, "off-merge", SessionStatus.OFFLINE);

            publisher.connect(MqttVersion.MQTT_5, "off-pub", true, 0, null);
            publisher.publishAndAwaitAck("off/t", "off-msg", MqttQoS.AT_LEAST_ONCE);

            try (RawMqttClient resumed = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, "off-merge", false, 30, null);
                assertTrue(ack.variableHeader().isSessionPresent());
                MqttPublishMessage received = receivePayload(resumed, "off-msg");
                try {
                    assertEquals(MqttQoS.AT_LEAST_ONCE, received.fixedHeader().qosLevel());
                } finally {
                    ReferenceCountUtil.release(received);
                }
                assertNull(resumed.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void qos2PubRelFanOutIsMerged() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "q2-sub", true, 0, null);
            subscriber.subscribeAndAwait("q2/#", option(MqttQoS.AT_LEAST_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            subscriber.subscribeAndAwait("q2/t", option(MqttQoS.EXACTLY_ONCE, false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "q2-pub", true, 0, null);

            publisher.publishQos2AndAwaitComplete("q2/t", "q2-msg");

            MqttPublishMessage received = receivePayload(subscriber, "q2-msg");
            try {
                assertEquals(MqttQoS.EXACTLY_ONCE, received.fixedHeader().qosLevel());
            } finally {
                ReferenceCountUtil.release(received);
            }
            assertNull(subscriber.awaitMessage(m -> m instanceof MqttPublishMessage, Duration.ofMillis(300)));
        } finally {
            broker.shutdown();
        }
    }
}
```

- [x] **Step 3: 运行网络测试**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5SubscriptionOptionsTest -Djmqx.network.tests=true test`
Expected: 9 tests pass。失败时先判断测试期望与设计，再决定修测试或生产代码；若发现生产缺陷，记录并修复后重跑。

- [x] **Step 4: 提交**

```bash
git add jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SubscriptionOptionsTest.java
git commit -m "test(v5): 订阅选项与重叠合并网络闭环"
```

---

## Task 11: 回归、基准与文档

**Files:**
- Modify: `jmqx-broker/README.md`
- Modify: `docs/superpowers/specs/2026-12-05-jmqx-mqtt5-phase-c-subscription-options-design.md`（验收勾选与基准）
- Modify: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`（Phase C 状态）

- [x] **Step 1: 运行全量测试**

```bash
mvn -pl jmqx-broker test
mvn -pl jmqx-broker -Djmqx.network.tests=true test
mvn -pl jmqx-broker -Djmqx.integration.tests=true test
mvn -pl jmqx-client -am -Djmqx.integration.tests=true test
```

Expected: 全绿。

- [x] **Step 2: 基准对比**

以 `f0364ef` 为 Phase C 前基线（临时 worktree），HEAD 与基线各跑 3 次 `MqttLoadBenchmarkTest`，取中位数，要求 HEAD ≥ 基线 90%。记录 baseline/HEAD/ratio。

- [x] **Step 3: 更新 README**

- `Subscription Identifier` 行改 ✅：SUBSCRIBE 报文级标识符，合并投递时携带全部匹配 ID；内存保留、跨重启不持久化。
- `订阅选项（No Local / RAP / Retain Handling）` 行改 ✅：说明三选项与重叠订阅合并规则（max QoS、RAP 任一、ID 并集）。
- `通配符订阅` 行补充 CONNACK `Wildcard Subscription Available=1`。
- `CONNACK 其它 Properties` 行补充 `Wildcard Subscription Available` 与 `Subscription Identifier Available`。

- [x] **Step 4: 更新设计/路线图**

- 设计文档 §10.3 勾选五项验收清单，写入基准数字。
- 路线图顶部状态与 §2 阶段状态改为 C 已完成（日期 2026-12-05），新增 `### Phase C 订阅选项` 完成记录（含基准比例）。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/README.md \
        docs/superpowers/plans/2026-12-05-jmqx-mqtt5-phase-c-subscription-options.md \
        docs/superpowers/specs/2026-12-05-jmqx-mqtt5-phase-c-subscription-options-design.md \
        docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md
git commit -m "docs(v5): Phase C 订阅选项验收完成"
```

---

## 自审记录

- **Spec coverage:** §3 状态模型 → Task 1/2/3；§4 RH → Task 5；§5 合并 → Task 6/7/8/9；§6 CONNACK → Task 4；§7 错误 → Task 3；§10 测试 → Task 10/11。
- **Placeholder scan:** 无 `TBD`/`TODO`/占位测试；Task 7/8 的扇出接线明确由 Task 10 的具体网络用例覆盖，Task 10 提供 9 个完整测试方法。
- **Type consistency:** `Subscription`、`SubscriptionDelivery.Delivery`、`GrantedSubscription`、`RetainedDelivery`、`MqttSession.putSubscription/removeSubscription/subscriptionFilters` 在任务间一致。

---

## 验收后加固（2026-12-05）

最终审查发现 2 个生产正确性缺陷、若干测试缺口与设计文档漂移，按下列方式修复；历史任务片段保持不变。

### 生产修复

- **A. 重订阅不再制造 registry 可见空窗**（`SubscribeProcessor.applySubscribeResult`）：删除重订阅时先 `removeSubscribeTopic` 再重加的分支，改为直接 `putSubscription` + `registrySubscribeTopic`。会话索引与最终下发 QoS 仍取最后一条授予结果；registry 中旧 QoS 可能保留（`SubscribeTopic.equals` 仅含 filter+session），代码注释已注明 registry QoS 非权威，投递以会话索引为准。
- **B. 补偿回滚不覆盖更新订阅**（`SubscribeProcessor.rollbackSubscribe`）：遍历 `granted` 时先比较 `session.getSubscription(filter)` 与本次 entry 的实例，不一致说明已被更新的 apply 或接管连接改写，直接跳过。同一报文重复 filter 时仅最后一条参与回滚。
- **C. `RetainMessage.of` 空属性保护**：用 `Optional.ofNullable(header.properties())` 包装后再读取 USER_PROPERTY，避免集群/API/Jackson 路径的空属性头导致 NPE 与保留消息丢失。

代码修复提交：`ed38e90`（`fix(v5): 消除重订阅注册表空窗并加固回滚`）。

### 测试补齐

- 单元测试（1 处更新 + 4 个新增）：
  - `SubscribeProcessorTest.duplicateFilterLastWriteWinsInIndexAndRegistry` 改为真实覆盖语义：registry 仅 1 项，会话索引 QoS 为最后一条，registry QoS 非权威。
  - 新增 `SubscribeProcessorTest.rollbackDoesNotOverwriteNewerSubscription`。
  - 新增 `SubscriptionDeliveryTest.packetIdExhaustionSkipsDelivery`。
  - 新增 `DefaultSessionManagerTest.publishWillMergesOverlappingSubscriptions`。
  - 新增 `RetainMessageTest.ofHandlesNullProperties`。
- 网络测试 3 个（追加到 `Mqtt5SubscriptionOptionsTest`，原 9 条不变）：
  - `invalidSubscriptionIdentifierDisconnectsWithProtocolError`（DISCONNECT 0x82）。
  - `resubscribeWithoutIdentifierClearsOldIdentifier`。
  - `duplicateFilterInSingleSubscribePacketUsesLastOption`。

网络用例提交：`f1a041b`（`test(v5): 补齐订阅选项边界网络用例`）。

### 验证结果

| 命令 | Tests run | Failures | Errors | Skipped | 结果 |
| --- | --- | --- | --- | --- | --- |
| `mvn -pl jmqx-broker test` | 302 | 0 | 0 | 59 | SUCCESS |
| `mvn -pl jmqx-broker -Dtest=Mqtt5SubscriptionOptionsTest -Djmqx.network.tests=true test` | 12 | 0 | 0 | 0 | SUCCESS |
| `mvn -pl jmqx-broker -Djmqx.network.tests=true test` | 302 | 0 | 0 | 7 | SUCCESS |
| `mvn -pl jmqx-broker -Djmqx.integration.tests=true test` | 302 | 0 | 0 | 53 | SUCCESS；BootstrapTest 4、MassiveConnectionTest 1、BrokerStressTest 1 通过 |

设计文档已同步 §3.3、§5.1/§5.2、§8、§9、§10.1、§10.2、§10.4、§13；文档对齐随本次 `docs(v5)` 提交。
