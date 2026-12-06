# jmqx MQTT v5 Phase E：共享订阅实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 jmqx Broker 中实现 MQTT 5 共享订阅：`$share/{shareName}/{filter}` 解析、组内轮询、集群感知选路、CONNACK 能力宣告，并与 QoS、SID、retained、离线队列和 Will 正确交互。

**Architecture:** 新增独立的 `SharedSubscriptionRegistry` 保存 `(shareName, baseFilter)` 组与在线成员；共享订阅不进入普通 `TopicRegistry`。发布侧由 `SharedSubscriptionDispatcher` 选择本地或远程目标，远程通过定向 `PUBLISH_SHARED` 集群事件投递；目标节点只向该组的一个在线成员下发。

**Tech Stack:** Java 17、Netty 4.1.119、Jackson、scalecube、Reactor、JUnit 5、Maven。

**依据:** `docs/superpowers/specs/2026-12-06-jmqx-mqtt5-phase-e-shared-subscriptions-design.md`

**执行约束:** 分支 `dev`；不推送；每个 Task 只提交本 Task 列出的文件；禁止 amend/rebase/reset；测试失败先修复再进入下一 Task。

---

## 文件结构

### 新增

| 文件 | 职责 |
| --- | --- |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/SharedTopicFilter.java` | `$share/{shareName}/{filter}` 解析与基础 filter 语法校验 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/TopicMatcher.java` | 与 `TreeNode` 一致的 `+`/`#` 匹配，用于集群共享路由 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/SharedSubscriptionRegistry.java` | 共享订阅注册表接口与 `SharedKey`/`Selection` |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/impl/DefaultSharedSubscriptionRegistry.java` | 基于 `TreeNode` 的匹配、组内游标与成员管理 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SharedGroup.java` | 集群 `PUBLISH_SHARED` 的组标识 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SharedSubscriptionDispatcher.java` | 本地/集群共享选路与投递 |
| 测试类 | `SharedTopicFilterTest`、`TopicMatcherTest`、`DefaultSharedSubscriptionRegistryTest`、`SharedSubscriptionDispatcherTest`、`Mqtt5SharedSubscriptionTest` |

### 修改

`SubscribeProcessor`、`UnsubscribeProcessor`、`PublishProcessor`、`CommonProcessor`、`DefaultSessionManager`、`SubscriptionDelivery`、`MessageWrapper`、`HeapMqttMessage`、`ClusterMessage`、`ClusterRegistry`、`ScubeClusterRegistry`、`ClusterReceiver`、`ServerCapabilities`、`ReceiveContext`、`AbstractReceiveContext`、`DefaultTopicRegistry`、`RawMqttClient`、README、路线图与相关测试。

---

## Task 1: 共享订阅解析与主题匹配

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/SharedTopicFilter.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/TopicMatcher.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/topic/SharedTopicFilterTest.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/topic/TopicMatcherTest.java`

- [x] **Step 1: 写 `SharedTopicFilterTest`**

```java
package plus.jmqx.broker.mqtt.topic;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SharedTopicFilterTest {

    @Test
    void parsesValidSharedFilters() {
        SharedTopicFilter.Parsed parsed = SharedTopicFilter.parse("$share/g/sensor/+");
        assertEquals("g", parsed.shareName());
        assertEquals("sensor/+", parsed.baseFilter());

        assertEquals("g", SharedTopicFilter.parse("$share/g/#").shareName());
        assertEquals("#", SharedTopicFilter.parse("$share/g/#").baseFilter());
        assertEquals("sensor/", SharedTopicFilter.parse("$share/g/sensor/").baseFilter());
        assertEquals("/", SharedTopicFilter.parse("$share/g//").baseFilter());
        assertEquals("$shareh/f", SharedTopicFilter.parse("$share/g/$shareh/f").baseFilter());
    }

    @Test
    void rejectsInvalidSharedFilters() {
        assertNull(SharedTopicFilter.parse("$share/"));
        assertNull(SharedTopicFilter.parse("$share/g"));
        assertNull(SharedTopicFilter.parse("$share//f"));
        assertNull(SharedTopicFilter.parse("$share/g/"));
        assertNull(SharedTopicFilter.parse("$share/g+/f"));
        assertNull(SharedTopicFilter.parse("$share/g#/f"));
        assertNull(SharedTopicFilter.parse("$share/g/$share/h/f"));
        assertNull(SharedTopicFilter.parse("$share/g/a/#/b"));
        assertNull(SharedTopicFilter.parse("$share/g/a+"));
        assertNull(SharedTopicFilter.parse("$share/g/a#"));
        assertEquals(SharedTopicFilter.Status.INVALID, SharedTopicFilter.status("$share/g/"));
    }

    @Test
    void leavesNonSharedFiltersAlone() {
        assertEquals(SharedTopicFilter.Status.NOT_SHARED, SharedTopicFilter.status("sensor/#"));
        assertEquals(SharedTopicFilter.Status.NOT_SHARED, SharedTopicFilter.status("server/$share/g/f"));
        assertEquals(SharedTopicFilter.Status.NOT_SHARED, SharedTopicFilter.status(null));
        assertFalse(SharedTopicFilter.isShared("sensor/#"));
        assertTrue(SharedTopicFilter.isShared("$share/g/f"));
    }

    @Test
    void validatesBaseFilterWildcardPlacement() {
        assertTrue(SharedTopicFilter.isValidFilter("a/#"));
        assertTrue(SharedTopicFilter.isValidFilter("#"));
        assertTrue(SharedTopicFilter.isValidFilter("a/+/b"));
        assertTrue(SharedTopicFilter.isValidFilter("+/+"));
        assertTrue(SharedTopicFilter.isValidFilter("a/"));
        assertTrue(SharedTopicFilter.isValidFilter("/"));
        assertFalse(SharedTopicFilter.isValidFilter("a/#/b"));
        assertFalse(SharedTopicFilter.isValidFilter("a+"));
        assertFalse(SharedTopicFilter.isValidFilter("#/a"));
        assertFalse(SharedTopicFilter.isValidFilter("a/#x"));
        assertFalse(SharedTopicFilter.isValidFilter(""));
        assertFalse(SharedTopicFilter.isValidFilter("a\u0000b"));
    }
}
```

- [x] **Step 2: 写 `TopicMatcherTest`（与 `TreeNode` 语义对齐）**

```java
package plus.jmqx.broker.mqtt.topic;

import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.impl.TreeTopicFilter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicMatcherTest {

    private static final String[] FILTERS = {
            "#", "+", "a", "a/#", "a/+", "a/b", "+/b", "a/+/c", "a/", "/+", "a//b", "$SYS/#"
    };

    private static final String[] TOPICS = {
            "a", "a/b", "a/b/c", "a/", "a//b", "b", "/b", "$SYS/x"
    };

    @Test
    void matchesTreeNodeSemantics() {
        for (String filter : FILTERS) {
            for (String topic : TOPICS) {
                assertEquals(treeMatches(filter, topic), TopicMatcher.matches(filter, topic),
                        "filter=[" + filter + "] topic=[" + topic + "]");
            }
        }
    }

    @Test
    void documentsParentLevelHashBehaviour() {
        assertTrue(TopicMatcher.matches("a/#", "a/b"));
        assertFalse(TopicMatcher.matches("a/#", "a"));
        assertTrue(TopicMatcher.matches("#", "a"));
        assertTrue(TopicMatcher.matches("a/+", "a/"));
        assertFalse(TopicMatcher.matches("a/+", "a"));
    }

    private static boolean treeMatches(String filter, String topic) {
        TreeTopicFilter tree = new TreeTopicFilter();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        tree.addSubscribeTopic(new SubscribeTopic(filter, MqttQoS.AT_MOST_ONCE, session));
        return !tree.getSubscribeByTopic(topic, MqttQoS.AT_MOST_ONCE).isEmpty();
    }
}
```

- [x] **Step 3: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest='SharedTopicFilterTest,TopicMatcherTest' test`

Expected: 编译失败，`SharedTopicFilter` / `TopicMatcher` 不存在。

- [x] **Step 4: 实现 `SharedTopicFilter`**

```java
package plus.jmqx.broker.mqtt.topic;

import plus.jmqx.broker.mqtt.util.TopicUtils;

/**
 * MQTT 5 共享订阅过滤器解析。
 *
 * <p>只有以 {@code $share/} 开头的过滤器进入共享解析；ShareName 不得为空且不得包含
 * {@code /}、{@code +}、{@code #}；baseFilter 不得为空、不得嵌套共享订阅，并按 MQTT
 * 通配符规则校验。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class SharedTopicFilter {

    public static final String PREFIX = "$share/";

    private SharedTopicFilter() {
    }

    /**
     * 共享过滤器判定结果。
     */
    public enum Status {
        /**
         * 普通主题过滤器。
         */
        NOT_SHARED,
        /**
         * 合法共享过滤器。
         */
        SHARED,
        /**
         * 结构或语法非法的共享过滤器。
         */
        INVALID
    }

    /**
     * 解析结果。
     *
     * @param shareName  共享组名
     * @param baseFilter 基础主题过滤器
     */
    public record Parsed(String shareName, String baseFilter) {
    }

    /**
     * 判断过滤器状态。
     *
     * @param filter 主题过滤器
     * @return 状态
     */
    public static Status status(String filter) {
        if (filter == null || !filter.startsWith(PREFIX)) {
            return Status.NOT_SHARED;
        }
        return parse(filter) == null ? Status.INVALID : Status.SHARED;
    }

    /**
     * 解析共享过滤器。
     *
     * @param filter 主题过滤器
     * @return 解析结果；非共享或非法时返回 {@code null}
     */
    public static Parsed parse(String filter) {
        if (filter == null || !filter.startsWith(PREFIX)) {
            return null;
        }
        String rest = filter.substring(PREFIX.length());
        int slash = rest.indexOf('/');
        if (slash <= 0 || slash == rest.length() - 1) {
            return null;
        }
        String shareName = rest.substring(0, slash);
        String baseFilter = rest.substring(slash + 1);
        if (shareName.indexOf('+') >= 0
                || shareName.indexOf('#') >= 0
                || shareName.indexOf('\u0000') >= 0) {
            return null;
        }
        if (!isValidFilter(baseFilter) || baseFilter.startsWith(PREFIX)) {
            return null;
        }
        return new Parsed(shareName, baseFilter);
    }

    /**
     * 是否结构上属于共享过滤器（不保证合法）。
     *
     * @param filter 主题过滤器
     * @return 是否以 {@code $share/} 开头
     */
    public static boolean isShared(String filter) {
        return filter != null && filter.startsWith(PREFIX);
    }

    /**
     * 校验主题过滤器语法。
     *
     * @param filter 主题过滤器
     * @return 是否合法
     */
    public static boolean isValidFilter(String filter) {
        if (filter == null || filter.isEmpty() || filter.indexOf('\u0000') >= 0) {
            return false;
        }
        String[] levels = TopicUtils.splitTopic(filter);
        for (int i = 0; i < levels.length; i++) {
            String level = levels[i];
            if ("#".equals(level)) {
                return i == levels.length - 1;
            }
            if (level.indexOf('#') >= 0) {
                return false;
            }
            if (level.indexOf('+') >= 0 && !"+".equals(level)) {
                return false;
            }
        }
        return true;
    }
}
```

- [x] **Step 5: 实现 `TopicMatcher`**

```java
package plus.jmqx.broker.mqtt.topic;

import plus.jmqx.broker.mqtt.util.TopicUtils;

/**
 * 主题过滤器匹配。
 *
 * <p>语义与 {@link TreeNode} 一致：{@code #} 只在其父节点仍有主题层级时命中，
 * 因此 {@code a/#} 匹配 {@code a/b} 但不匹配父级 {@code a}。共享集群路由使用本类；
 * 普通订阅与普通集群路由的既有 {@code matchFilter} 不改动。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class TopicMatcher {

    private TopicMatcher() {
    }

    /**
     * 判断主题过滤器是否匹配主题。
     *
     * @param filter 主题过滤器
     * @param topic  实际主题
     * @return 是否匹配
     */
    public static boolean matches(String filter, String topic) {
        if (filter == null || topic == null) {
            return false;
        }
        String[] filterLevels = TopicUtils.splitTopic(filter);
        String[] topicLevels = TopicUtils.splitTopic(topic);
        if (filterLevels.length == 0 || topicLevels.length == 0) {
            return false;
        }
        return match(filterLevels, 0, topicLevels, 0);
    }

    private static boolean match(String[] filter, int filterIndex, String[] topic, int topicIndex) {
        if (filterIndex == filter.length) {
            return topicIndex == topic.length;
        }
        if (topicIndex == topic.length) {
            return false;
        }
        String level = filter[filterIndex];
        if ("#".equals(level)) {
            return topicIndex < topic.length;
        }
        if ("+".equals(level) || level.equals(topic[topicIndex])) {
            return match(filter, filterIndex + 1, topic, topicIndex + 1);
        }
        return false;
    }
}
```

- [x] **Step 6: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest='SharedTopicFilterTest,TopicMatcherTest' test`

Expected: BUILD SUCCESS，全部测试通过。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/SharedTopicFilter.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/topic/TopicMatcher.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/topic/SharedTopicFilterTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/topic/TopicMatcherTest.java
git commit -m "feat(v5): 增加共享订阅解析与主题匹配"
```

---

## Task 2: 共享订阅注册表

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/SharedSubscriptionRegistry.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/impl/DefaultSharedSubscriptionRegistry.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/registry/DefaultSharedSubscriptionRegistryTest.java`

- [x] **Step 1: 写注册表测试**

```java
package plus.jmqx.broker.mqtt.registry;

import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultSharedSubscriptionRegistryTest {

    @Test
    void matchesExactAndWildcardGroups() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        MqttSession session = session("c1", "$share/g/sensor/+");
        registry.register(key("g", "sensor/+"), session);

        assertEquals(List.of(key("g", "sensor/+")), registry.match("sensor/1"));
        assertTrue(registry.match("sensor").isEmpty());
        assertTrue(registry.match("sensor/1/2").isEmpty());

        registry.register(key("h", "#"), session("c2", "$share/h/#"));
        assertEquals(2, registry.match("sensor/1").size());
    }

    @Test
    void roundRobinsMembersAndSkipsOffline() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        MqttSession first = session("c1", "$share/g/t");
        MqttSession second = session("c2", "$share/g/t");
        registry.register(key("g", "t"), first);
        registry.register(key("g", "t"), second);

        assertSame(first, registry.select(key("g", "t")).session());
        assertSame(second, registry.select(key("g", "t")).session());
        assertSame(first, registry.select(key("g", "t")).session());

        first.setStatus(SessionStatus.OFFLINE);
        assertSame(second, registry.select(key("g", "t")).session());
        assertSame(second, registry.select(key("g", "t")).session());
        assertTrue(registry.hasOnlineMember(key("g", "t")));
    }

    @Test
    void duplicateRegistrationDoesNotDuplicateMember() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        MqttSession session = session("c1", "$share/g/t");
        registry.register(key("g", "t"), session);
        registry.register(key("g", "t"), session);

        assertSame(session, registry.select(key("g", "t")).session());
        registry.unregister(key("g", "t"), session);
        assertFalse(registry.hasMembers(key("g", "t")));
        assertNull(registry.select(key("g", "t")));
    }

    @Test
    void separatesShareNamesAndRemovesSession() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        MqttSession session = session("c1", "$share/g1/t/+");
        session.putSubscription(subscription("$share/g2/t/+"));
        registry.register(key("g1", "t/+"), session);
        registry.register(key("g2", "t/+"), session);

        assertEquals(2, registry.match("t/1").size());
        assertEquals(1, registry.count());

        registry.removeSession(session);
        assertFalse(registry.hasMembers(key("g1", "t/+")));
        assertFalse(registry.hasMembers(key("g2", "t/+")));
        assertTrue(registry.match("t/1").isEmpty());
    }

    @Test
    void matchCacheIsInvalidatedOnRegistrationChange() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        assertTrue(registry.match("t/1").isEmpty());

        MqttSession session = session("c1", "$share/g/t/+");
        registry.register(key("g", "t/+"), session);
        assertEquals(List.of(key("g", "t/+")), registry.match("t/1"));

        registry.unregister(key("g", "t/+"), session);
        assertTrue(registry.match("t/1").isEmpty());
    }

    private static SharedSubscriptionRegistry.SharedKey key(String shareName, String filter) {
        return new SharedSubscriptionRegistry.SharedKey(shareName, filter);
    }

    private static Subscription subscription(String fullFilter) {
        return new Subscription(fullFilter, MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
    }

    private static MqttSession session(String clientId, String fullFilter) {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId(clientId);
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        session.putSubscription(subscription(fullFilter));
        return session;
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSharedSubscriptionRegistryTest test`

Expected: 编译失败，接口/实现不存在。

- [x] **Step 3: 实现接口**

```java
package plus.jmqx.broker.mqtt.registry;

import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;

/**
 * 共享订阅注册表。
 *
 * <p>按 {@code (shareName, baseFilter)} 分组；组内成员按轮询选路。成员不因会话离线而移除，
 * 选路时跳过非在线成员；会话销毁时调用 {@link #removeSession(MqttSession)} 清理。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface SharedSubscriptionRegistry {

    /**
     * 共享组键。
     *
     * @param shareName  共享组名
     * @param baseFilter 基础主题过滤器
     */
    record SharedKey(String shareName, String baseFilter) {
    }

    /**
     * 选中的成员及其当前订阅。
     *
     * @param session      成员会话
     * @param subscription 会话索引中的当前订阅
     */
    record Selection(MqttSession session, Subscription subscription) {
    }

    /**
     * 注册成员。
     *
     * @param key     共享组键
     * @param session 成员会话
     */
    void register(SharedKey key, MqttSession session);

    /**
     * 移除成员。
     *
     * @param key     共享组键
     * @param session 成员会话
     */
    void unregister(SharedKey key, MqttSession session);

    /**
     * 移除会话的全部共享成员关系。
     *
     * @param session 会话
     */
    void removeSession(MqttSession session);

    /**
     * 返回匹配主题的共享组。
     *
     * @param topicName 实际主题
     * @return 共享组键列表
     */
    List<SharedKey> match(String topicName);

    /**
     * 组内轮询一个在线成员。
     *
     * @param key 共享组键
     * @return 选中成员；无可用成员返回 {@code null}
     */
    Selection select(SharedKey key);

    /**
     * 组内是否还有成员（含离线）。
     *
     * @param key 共享组键
     * @return 是否有成员
     */
    boolean hasMembers(SharedKey key);

    /**
     * 组内是否有在线成员。
     *
     * @param key 共享组键
     * @return 是否有在线成员
     */
    boolean hasOnlineMember(SharedKey key);

    /**
     * 共享组总数。
     *
     * @return 组数
     */
    int count();
}
```

- [x] **Step 4: 实现默认注册表**

```java
package plus.jmqx.broker.mqtt.registry.impl;

import io.netty.handler.codec.mqtt.MqttQoS;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.topic.TreeNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 默认共享订阅注册表。
 *
 * <p>匹配复用 {@link TreeNode}，保证与普通订阅一致的 {@code +}/{@code #} 语义；
 * 组内成员使用写时复制列表，选路使用每组独立的原子游标。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public class DefaultSharedSubscriptionRegistry implements SharedSubscriptionRegistry {

    private static final int MATCH_CACHE_LIMIT = 2048;

    private final ConcurrentHashMap<SharedKey, Group> groups = new ConcurrentHashMap<>();

    private final ConcurrentHashMap<MqttSession, Set<SharedKey>> sessionGroups = new ConcurrentHashMap<>();

    private final TreeNode root = new TreeNode("root");

    private final Map<String, List<SharedKey>> matchCache =
            Collections.synchronizedMap(new LinkedHashMap<String, List<SharedKey>>(64, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, List<SharedKey>> eldest) {
                    return size() > MATCH_CACHE_LIMIT;
                }
            });

    /**
     * 注册成员。
     *
     * @param key     共享组键
     * @param session 成员会话
     */
    @Override
    public void register(SharedKey key, MqttSession session) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(session, "session");
        Group group = groups.computeIfAbsent(key, ignored -> new Group());
        group.members.addIfAbsent(session);
        sessionGroups.computeIfAbsent(session, ignored -> ConcurrentHashMap.newKeySet()).add(key);

        Subscription subscription = session.getSubscription(fullFilter(key));
        MqttQoS qos = subscription == null ? MqttQoS.AT_MOST_ONCE : subscription.getGrantedQos();
        root.addSubscribeTopic(new SharedSubscribeTopic(
                key.baseFilter(), qos, session, key.shareName()));
        invalidateMatchCache();
    }

    /**
     * 移除成员。
     *
     * @param key     共享组键
     * @param session 成员会话
     */
    @Override
    public void unregister(SharedKey key, MqttSession session) {
        if (key == null || session == null) {
            return;
        }
        Group group = groups.get(key);
        if (group != null) {
            group.members.remove(session);
            if (group.members.isEmpty()) {
                groups.remove(key, group);
            }
        }
        Set<SharedKey> keys = sessionGroups.get(session);
        if (keys != null) {
            keys.remove(key);
            if (keys.isEmpty()) {
                sessionGroups.remove(session, keys);
            }
        }
        root.removeSubscribeTopic(new SharedSubscribeTopic(
                key.baseFilter(), MqttQoS.AT_MOST_ONCE, session, key.shareName()));
        invalidateMatchCache();
    }

    /**
     * 移除会话的全部共享成员关系。
     *
     * @param session 会话
     */
    @Override
    public void removeSession(MqttSession session) {
        Set<SharedKey> keys = sessionGroups.remove(session);
        if (keys == null || keys.isEmpty()) {
            return;
        }
        for (SharedKey key : List.copyOf(keys)) {
            unregister(key, session);
        }
    }

    /**
     * 返回匹配主题的共享组。
     *
     * @param topicName 实际主题
     * @return 共享组键列表
     */
    @Override
    public List<SharedKey> match(String topicName) {
        if (topicName == null || topicName.isEmpty() || groups.isEmpty()) {
            return List.of();
        }
        List<SharedKey> cached = matchCache.get(topicName);
        if (cached != null) {
            return cached;
        }
        List<SubscribeTopic> matched = root.getSubscribeByTopic(topicName);
        if (matched.isEmpty()) {
            List<SharedKey> empty = List.of();
            matchCache.put(topicName, empty);
            return empty;
        }
        Set<SharedKey> keys = new LinkedHashSet<>();
        for (SubscribeTopic topic : matched) {
            SharedSubscribeTopic shared = (SharedSubscribeTopic) topic;
            keys.add(new SharedKey(shared.getShareName(), shared.getTopicFilter()));
        }
        List<SharedKey> result = List.copyOf(keys);
        matchCache.put(topicName, result);
        return result;
    }

    /**
     * 组内轮询一个在线成员。
     *
     * @param key 共享组键
     * @return 选中成员；无可用成员返回 {@code null}
     */
    @Override
    public Selection select(SharedKey key) {
        Group group = groups.get(key);
        if (group == null) {
            return null;
        }
        MqttSession[] members = group.members.toArray(new MqttSession[0]);
        int size = members.length;
        if (size == 0) {
            return null;
        }
        int start = Math.floorMod(group.cursor.getAndIncrement(), size);
        String fullFilter = fullFilter(key);
        for (int i = 0; i < size; i++) {
            MqttSession session = members[(start + i) % size];
            if (session.getStatus() != SessionStatus.ONLINE) {
                continue;
            }
            Subscription subscription = session.getSubscription(fullFilter);
            if (subscription != null) {
                return new Selection(session, subscription);
            }
        }
        return null;
    }

    /**
     * 组内是否还有成员（含离线）。
     *
     * @param key 共享组键
     * @return 是否有成员
     */
    @Override
    public boolean hasMembers(SharedKey key) {
        Group group = groups.get(key);
        return group != null && !group.members.isEmpty();
    }

    /**
     * 组内是否有在线成员。
     *
     * @param key 共享组键
     * @return 是否有在线成员
     */
    @Override
    public boolean hasOnlineMember(SharedKey key) {
        Group group = groups.get(key);
        if (group == null) {
            return false;
        }
        String fullFilter = fullFilter(key);
        for (MqttSession session : group.members) {
            if (session.getStatus() == SessionStatus.ONLINE
                    && session.getSubscription(fullFilter) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * 共享组总数。
     *
     * @return 组数
     */
    @Override
    public int count() {
        return groups.size();
    }

    private static String fullFilter(SharedKey key) {
        return "$share/" + key.shareName() + "/" + key.baseFilter();
    }

    private void invalidateMatchCache() {
        matchCache.clear();
    }

    private static final class Group {
        private final CopyOnWriteArrayList<MqttSession> members = new CopyOnWriteArrayList<>();
        private final AtomicInteger cursor = new AtomicInteger();
    }

    private static final class SharedSubscribeTopic extends SubscribeTopic {
        private final String shareName;

        private SharedSubscribeTopic(String baseFilter, MqttQoS qos,
                                     MqttSession session, String shareName) {
            super(baseFilter, qos, session);
            this.shareName = shareName;
        }

        private String getShareName() {
            return shareName;
        }

        @Override
        public boolean equals(Object o) {
            if (!super.equals(o)) {
                return false;
            }
            return shareName.equals(((SharedSubscribeTopic) o).shareName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), shareName);
        }
    }
}
```

- [x] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSharedSubscriptionRegistryTest test`

Expected: BUILD SUCCESS。

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/SharedSubscriptionRegistry.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/registry/impl/DefaultSharedSubscriptionRegistry.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/registry/DefaultSharedSubscriptionRegistryTest.java
git commit -m "feat(v5): 增加共享订阅注册表"
```

---

## Task 3: 集群消息模型

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/HeapMqttMessage.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterMessage.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MessageWrapper.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SharedGroup.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/cluster/ClusterReceiverTest.java`
- Test: `jmqx-cluster/src/test/java/plus/jmqx/broker/cluster/ClusterMessageCodecTest.java`

- [x] **Step 1: 写 `ClusterReceiverTest` 共享用例**

在 `ClusterReceiverTest` 增加：

```java
@Test
void sharedPublishTargetPopulatesWrapperGroupWithoutClientId() {
    HeapMqttMessage heap = HeapMqttMessage.builder()
            .timestamp(RECEIVED_AT)
            .clientId("publisher")
            .topic("t/1")
            .qos(0)
            .retain(false)
            .message("payload")
            .shareName("g")
            .shareFilter("t/+")
            .build();

    MessageWrapper<MqttMessage> wrapper = ClusterReceiver.getMqttMessage(
            heap, ClusterMessage.ClusterEvent.PUBLISH_SHARED);
    MqttPublishMessage publish = (MqttPublishMessage) wrapper.getMessage();
    try {
        assertNull(wrapper.getClientId());
        assertEquals(new SharedGroup("g", "t/+"), wrapper.getSharedGroup());
    } finally {
        MessageUtils.safeRelease(publish);
    }
}
```

补充 import：

```java
import plus.jmqx.broker.mqtt.message.SharedGroup;
import static org.junit.jupiter.api.Assertions.assertNull;
```

- [x] **Step 2: 在 `ClusterMessageCodecTest` 增加共享字段往返**

```java
@Test
void roundTripsSharedPublishFieldsAndTargetNode() throws Exception {
    HeapMqttMessage heap = HeapMqttMessage.builder()
            .timestamp(4L)
            .clientId("c5")
            .topic("t/5")
            .qos(1)
            .retain(false)
            .message("payload")
            .shareName("g")
            .shareFilter("t/+")
            .build();
    ClusterMessage clusterMessage = new ClusterMessage(
            heap, ClusterMessage.ClusterEvent.PUBLISH_SHARED);
    clusterMessage.setTargetNode("ns:node-2");

    ClusterMessage decoded = assertInstanceOf(ClusterMessage.class,
            roundTrip(Message.withData(clusterMessage).build()).data());

    assertEquals(ClusterMessage.ClusterEvent.PUBLISH_SHARED, decoded.getClusterEvent());
    assertEquals("ns:node-2", decoded.getTargetNode());
    HeapMqttMessage decodedHeap = assertInstanceOf(HeapMqttMessage.class, decoded.getMessage());
    assertEquals("g", decodedHeap.getShareName());
    assertEquals("t/+", decodedHeap.getShareFilter());
}
```

- [x] **Step 3: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ClusterReceiverTest test`

Expected: 编译失败，`shareName` / `sharedGroup` / `PUBLISH_SHARED` 不存在。

Run: `mvn -pl jmqx-cluster -Dtest=ClusterMessageCodecTest test`

Expected: 编译失败。

- [x] **Step 4: 修改消息模型**

`HeapMqttMessage` 在 `properties` 后增加：

```java
    /**
     * 共享组名（PUBLISH_SHARED 使用）。
     */
    private String shareName;

    /**
     * 共享基础主题过滤器（PUBLISH_SHARED 使用）。
     */
    private String shareFilter;
```

`ClusterMessage` 在 `message` 后增加：

```java
    /**
     * 定向节点 ID（PUBLISH_SHARED 使用）。
     */
    private String targetNode;
```

`ClusterEvent` 末尾增加：

```java
        /**
         * 向共享组定向发布
         */
        PUBLISH_SHARED
```

新增 `SharedGroup`：

```java
package plus.jmqx.broker.mqtt.message;

import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;

/**
 * 集群共享发布目标组。
 *
 * @param shareName 共享组名
 * @param filter    基础主题过滤器
 * @author maxid
 * @since 2026/12/6
 */
public record SharedGroup(String shareName, String filter) {

    /**
     * 转换为注册表键。
     *
     * @return 共享组键
     */
    public SharedSubscriptionRegistry.SharedKey key() {
        return new SharedSubscriptionRegistry.SharedKey(shareName, filter);
    }
}
```

`MessageWrapper` 在 `clientId` 后增加：

```java
    /**
     * 共享发布目标组（PUBLISH_SHARED 使用）。
     */
    private SharedGroup sharedGroup;
```

- [x] **Step 5: 修改 `ClusterReceiver.getMqttMessage`**

在设置 `PUBLISH_TARGET` 之后增加：

```java
        } else if (PUBLISH_SHARED.equals(event)) {
            wrapper.setSharedGroup(new SharedGroup(message.getShareName(), message.getShareFilter()));
        }
```

同时增加静态导入：

```java
import static plus.jmqx.broker.cluster.ClusterMessage.ClusterEvent.PUBLISH_SHARED;
```

- [x] **Step 6: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=ClusterReceiverTest test`

Run: `mvn -pl jmqx-cluster -Dtest=ClusterMessageCodecTest test`

Expected: BUILD SUCCESS。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/HeapMqttMessage.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterMessage.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MessageWrapper.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SharedGroup.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/cluster/ClusterReceiverTest.java \
        jmqx-cluster/src/test/java/plus/jmqx/broker/cluster/ClusterMessageCodecTest.java
git commit -m "feat(v5): 增加共享订阅集群消息模型"
```

---

## Task 4: 集群共享路由与 `PUBLISH_SHARED` 接收

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterRegistry.java`
- Modify: `jmqx-cluster/src/main/java/plus/jmqx/broker/cluster/ScubeClusterRegistry.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java`
- Test: `jmqx-cluster/src/test/java/plus/jmqx/broker/cluster/ScubeClusterRegistryTest.java`

- [x] **Step 1: 写 `ScubeClusterRegistry` 共享路由测试**

在 `ScubeClusterRegistryTest` 增加：

```java
@Test
void sharedRoutesResolveMatchingFiltersAndExcludeLocalNode() throws Exception {
    ScubeClusterRegistry registry = new ScubeClusterRegistry();
    setLocalNode(registry, "ns:A");
    registry.subscribeSharedTopic("g", "t/+", "ns:B");
    registry.subscribeSharedTopic("g", "t/+", "ns:A");
    registry.subscribeSharedTopic("h", "other/#", "ns:C");

    List<ClusterRegistry.SharedRoute> routes = registry.resolveSharedRoutes("t/1");

    assertEquals(1, routes.size());
    assertEquals("g", routes.get(0).shareName());
    assertEquals("t/+", routes.get(0).filter());
    assertEquals(java.util.Set.of("ns:B"), routes.get(0).nodeIds());
}

@Test
void unsubscribeSharedTopicRemovesOnlyLastNode() throws Exception {
    ScubeClusterRegistry registry = new ScubeClusterRegistry();
    setLocalNode(registry, "ns:A");
    registry.subscribeSharedTopic("g", "t/+", "ns:B");
    registry.subscribeSharedTopic("g", "t/+", "ns:C");

    registry.unsubscribeSharedTopic("g", "t/+", "ns:B");
    assertEquals(1, registry.resolveSharedRoutes("t/1").size());
    assertEquals(java.util.Set.of("ns:C"), registry.resolveSharedRoutes("t/1").get(0).nodeIds());

    registry.unsubscribeSharedTopic("g", "t/+", "ns:C");
    assertTrue(registry.resolveSharedRoutes("t/1").isEmpty());
}

@Test
void sharedTargetNodeOverridesOtherRouting() throws Exception {
    ScubeClusterRegistry registry = new ScubeClusterRegistry();
    setLocalNode(registry, "ns:A");
    ClusterMessage message = new ClusterMessage(new Object(), ClusterMessage.ClusterEvent.PUBLISH_SHARED);
    message.setTargetNode("ns:B");
    assertEquals("ns:B", registry.resolveTargetNode(message));
}

@Test
void removeSharedRouteByNodeClearsItsRoutes() throws Exception {
    ScubeClusterRegistry registry = new ScubeClusterRegistry();
    setLocalNode(registry, "ns:A");
    registry.subscribeSharedTopic("g", "t/+", "ns:B");
    registry.subscribeSharedTopic("h", "#", "ns:B");

    registry.removeSharedRouteByNode("ns:B");

    assertTrue(registry.resolveSharedRoutes("t/1").isEmpty());
}

private static void setLocalNode(ScubeClusterRegistry registry, String nodeId) throws Exception {
    Field field = ScubeClusterRegistry.class.getDeclaredField("localNodeId");
    field.setAccessible(true);
    field.set(registry, nodeId);
}
```

补充 import：

```java
import java.util.List;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-cluster -Dtest=ScubeClusterRegistryTest test`

Expected: 编译失败，共享路由方法不存在。

- [x] **Step 3: 扩展 `ClusterRegistry`**

增加 import：

```java
import java.util.Set;
```

在接口中增加：

```java
    /**
     * 共享路由。
     *
     * @param shareName 共享组名
     * @param filter    基础主题过滤器
     * @param nodeIds   有成员的远程节点
     */
    record SharedRoute(String shareName, String filter, Set<String> nodeIds) {
    }

    /**
     * 注册共享订阅路由。
     *
     * @param shareName 共享组名
     * @param filter    基础主题过滤器
     * @param nodeId    节点 ID
     */
    default void subscribeSharedTopic(String shareName, String filter, String nodeId) {
    }

    /**
     * 移除共享订阅路由。
     *
     * @param shareName 共享组名
     * @param filter    基础主题过滤器
     * @param nodeId    节点 ID
     */
    default void unsubscribeSharedTopic(String shareName, String filter, String nodeId) {
    }

    /**
     * 解析主题匹配的共享路由。
     *
     * @param topic 实际主题
     * @return 共享路由列表；节点集合已排除本节点
     */
    default List<SharedRoute> resolveSharedRoutes(String topic) {
        return List.of();
    }
```

- [x] **Step 4: 实现 `ScubeClusterRegistry` 共享路由**

增加字段：

```java
    /**
     * 共享路由表：共享组 -> 有成员的节点集合
     */
    private final Map<SharedSubscriptionRegistry.SharedKey, Set<String>> sharedTopicNodes =
            new ConcurrentHashMap<>();

    /**
     * 共享前缀索引：前缀 -> 共享组键集合
     */
    private final Map<String, Set<SharedSubscriptionRegistry.SharedKey>> sharedPrefixIndex =
            new ConcurrentHashMap<>();

    /**
     * 共享路由匹配缓存：topic 前缀 -> (topic -> 共享组键)
     */
    private final Map<String, Map<String, Set<SharedSubscriptionRegistry.SharedKey>>> sharedMatchCache =
            new ConcurrentHashMap<>();
```

增加 import：

```java
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.TopicMatcher;
```

增加方法：

```java
    /**
     * 注册共享订阅路由
     *
     * @param shareName 共享组名
     * @param filter    基础主题过滤器
     * @param nodeId    节点 ID
     */
    @Override
    public void subscribeSharedTopic(String shareName, String filter, String nodeId) {
        if (shareName == null || filter == null || nodeId == null) {
            return;
        }
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey(shareName, filter);
        sharedTopicNodes.computeIfAbsent(key, ignored -> ConcurrentHashMap.newKeySet()).add(nodeId);
        String prefix = extractPrefix(filter);
        sharedPrefixIndex.computeIfAbsent(prefix, ignored -> ConcurrentHashMap.newKeySet()).add(key);
        sharedMatchCache.clear();
        log.debug("shared topic route added: share={}, filter=[{}] -> node=[{}]",
                shareName, filter, nodeId);
    }

    /**
     * 移除共享订阅路由
     *
     * @param shareName 共享组名
     * @param filter    基础主题过滤器
     * @param nodeId    节点 ID
     */
    @Override
    public void unsubscribeSharedTopic(String shareName, String filter, String nodeId) {
        if (shareName == null || filter == null || nodeId == null) {
            return;
        }
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey(shareName, filter);
        sharedTopicNodes.computeIfPresent(key, (ignored, nodes) -> {
            nodes.remove(nodeId);
            return nodes.isEmpty() ? null : nodes;
        });
        if (!sharedTopicNodes.containsKey(key)) {
            String prefix = extractPrefix(filter);
            Set<SharedSubscriptionRegistry.SharedKey> keys = sharedPrefixIndex.get(prefix);
            if (keys != null) {
                keys.remove(key);
                if (keys.isEmpty()) {
                    sharedPrefixIndex.remove(prefix);
                }
            }
        }
        sharedMatchCache.clear();
        log.debug("shared topic route removed: share={}, filter=[{}] -> node=[{}]",
                shareName, filter, nodeId);
    }

    /**
     * 解析主题匹配的共享路由
     *
     * @param topic 实际主题
     * @return 共享路由列表
     */
    @Override
    public List<ClusterRegistry.SharedRoute> resolveSharedRoutes(String topic) {
        if (topic == null || sharedTopicNodes.isEmpty()) {
            return List.of();
        }
        String prefix = extractPrefix(topic);
        Set<SharedSubscriptionRegistry.SharedKey> candidates = sharedCandidates(prefix);
        if (candidates.isEmpty()) {
            return List.of();
        }
        Map<String, Set<SharedSubscriptionRegistry.SharedKey>> bucket =
                sharedMatchCache.computeIfAbsent(prefix, ignored -> lruSharedMap());
        Set<SharedSubscriptionRegistry.SharedKey> matched = bucket.get(topic);
        if (matched == null) {
            Set<SharedSubscriptionRegistry.SharedKey> keys = new HashSet<>();
            for (SharedSubscriptionRegistry.SharedKey key : candidates) {
                if (TopicMatcher.matches(key.baseFilter(), topic)) {
                    keys.add(key);
                }
            }
            matched = Collections.unmodifiableSet(keys);
            bucket.put(topic, matched);
        }
        List<ClusterRegistry.SharedRoute> routes = new ArrayList<>(matched.size());
        String local = localNodeId;
        for (SharedSubscriptionRegistry.SharedKey key : matched) {
            Set<String> nodes = sharedTopicNodes.get(key);
            if (nodes == null || nodes.isEmpty()) {
                continue;
            }
            Set<String> remote = new HashSet<>(nodes);
            if (local != null) {
                remote.remove(local);
            }
            if (!remote.isEmpty()) {
                routes.add(new ClusterRegistry.SharedRoute(
                        key.shareName(), key.baseFilter(), remote));
            }
        }
        return routes;
    }

    private Set<SharedSubscriptionRegistry.SharedKey> sharedCandidates(String prefix) {
        Set<SharedSubscriptionRegistry.SharedKey> candidates = new HashSet<>();
        addSharedCandidates(candidates, prefix);
        addSharedCandidates(candidates, "#");
        addSharedCandidates(candidates, "+");
        addSharedCandidates(candidates, "");
        return candidates;
    }

    private void addSharedCandidates(Set<SharedSubscriptionRegistry.SharedKey> target, String prefix) {
        Set<SharedSubscriptionRegistry.SharedKey> keys = sharedPrefixIndex.get(prefix);
        if (keys != null) {
            target.addAll(keys);
        }
    }

    private Map<String, Set<SharedSubscriptionRegistry.SharedKey>> lruSharedMap() {
        return Collections.synchronizedMap(
                new LinkedHashMap<String, Set<SharedSubscriptionRegistry.SharedKey>>(64, 0.75f, true) {
                    @Override
                    protected boolean removeEldestEntry(
                            Map.Entry<String, Set<SharedSubscriptionRegistry.SharedKey>> eldest) {
                        return size() > MATCH_CACHE_ENTRY;
                    }
                });
    }

    /**
     * 移除指定节点的全部共享路由
     *
     * @param nodeId 节点 ID
     */
    void removeSharedRouteByNode(String nodeId) {
        int[] count = {0};
        sharedTopicNodes.values().forEach(nodes -> {
            if (nodes.remove(nodeId)) {
                count[0]++;
            }
        });
        sharedTopicNodes.entrySet().removeIf(e -> e.getValue().isEmpty());
        sharedPrefixIndex.clear();
        sharedTopicNodes.keySet().forEach(key -> sharedPrefixIndex
                .computeIfAbsent(extractPrefix(key.baseFilter()), ignored -> ConcurrentHashMap.newKeySet())
                .add(key));
        sharedMatchCache.clear();
        if (count[0] > 0) {
            log.info("cleared {} shared routes for leaving node [{}]", count[0], nodeId);
        }
    }
```

在 `resolveTargetNode` 开头增加：

```java
        if (clusterMessage.getTargetNode() != null) {
            return clusterMessage.getTargetNode();
        }
```

在 `spreadMessage` 中调整：

```java
        String targetNode = resolveTargetNode(clusterMessage);
        if (targetNode != null) {
            if (targetNode.equals(localNodeId)) {
                return Mono.empty();
            }
            if (ClusterMessage.ClusterEvent.PUBLISH_SHARED.equals(clusterMessage.getClusterEvent())) {
                return sendToMemberExact(targetNode, clusterMessage);
            }
            return sendToMember(targetNode, clusterMessage);
        }
        if (ClusterMessage.ClusterEvent.PUBLISH.equals(clusterMessage.getClusterEvent())) {
            return spreadPublish(clusterMessage);
        }
        if (ClusterMessage.ClusterEvent.PUBLISH_SHARED.equals(clusterMessage.getClusterEvent())) {
            log.warn("PUBLISH_SHARED without target node, drop");
            MetricsManagerHolder.get().recordDroppedMessage("shared_route_missing");
            return Mono.empty();
        }
        return broadcastToAll(clusterMessage);
```

增加精确发送方法：

```java
    /**
     * 精确发送到指定节点；目标不存在时丢弃，不回退广播
     *
     * @param nodeId         节点 ID
     * @param clusterMessage 集群消息
     * @return 处理结果
     */
    private Mono<Void> sendToMemberExact(String nodeId, ClusterMessage clusterMessage) {
        return cluster.members().stream()
                .filter(member -> nodeId.equals(member.namespace() + ":" + member.alias()))
                .findFirst()
                .map(member -> cluster.send(member, Message.withData(clusterMessage).build()).then())
                .orElseGet(() -> {
                    log.warn("shared target node [{}] not found, drop message", nodeId);
                    MetricsManagerHolder.get().recordDroppedMessage("shared_route_missing");
                    return Mono.empty();
                });
    }
```

在成员 REMOVED 分支增加：

```java
                    removeSharedRouteByNode(nodeId);
```

在 `shutdown` 中增加：

```java
            sharedTopicNodes.clear();
            sharedPrefixIndex.clear();
            sharedMatchCache.clear();
```

- [x] **Step 5: 修改 `ClusterReceiver`**

增加 import：

```java
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
```

`SUBSCRIBE` 分支改为：

```java
                                } else if (SUBSCRIBE.equals(event)) {
                                    SubscribeTopicMessage stm = (SubscribeTopicMessage) message.getMessage();
                                    ClusterRegistry registry = context.getClusterRegistry();
                                    SharedTopicFilter.Status status =
                                            SharedTopicFilter.status(stm.getTopicFilter());
                                    if (status == SharedTopicFilter.Status.SHARED) {
                                        SharedTopicFilter.Parsed parsed =
                                                SharedTopicFilter.parse(stm.getTopicFilter());
                                        if (stm.isSubscribe()) {
                                            registry.subscribeSharedTopic(parsed.shareName(),
                                                    parsed.baseFilter(), stm.getNodeId());
                                        } else {
                                            registry.unsubscribeSharedTopic(parsed.shareName(),
                                                    parsed.baseFilter(), stm.getNodeId());
                                        }
                                    } else if (status == SharedTopicFilter.Status.INVALID) {
                                        log.warn("invalid shared subscription filter from cluster: {}",
                                                stm.getTopicFilter());
                                    } else if (stm.isSubscribe()) {
                                        registry.subscribeTopic(stm.getTopicFilter(), stm.getNodeId());
                                    } else {
                                        registry.unsubscribeTopic(stm.getTopicFilter(), stm.getNodeId());
                                    }
                                } else {
```

`PUBLISH` 分支条件改为：

```java
                                if (PUBLISH.equals(event) || PUBLISH_TARGET.equals(event)
                                        || PUBLISH_SHARED.equals(event)) {
```

- [x] **Step 6: 运行测试确认通过**

Run: `mvn -pl jmqx-cluster -Dtest=ScubeClusterRegistryTest test`

Expected: BUILD SUCCESS。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterRegistry.java \
        jmqx-cluster/src/main/java/plus/jmqx/broker/cluster/ScubeClusterRegistry.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java \
        jmqx-cluster/src/test/java/plus/jmqx/broker/cluster/ScubeClusterRegistryTest.java
git commit -m "feat(v5): 增加集群共享订阅路由"
```

---

## Task 5: 投递计划与共享订阅分发器

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SubscriptionDelivery.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SharedSubscriptionDispatcher.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/SubscriptionDeliveryTest.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/SharedSubscriptionDispatcherTest.java`

- [x] **Step 1: 在 `SubscriptionDeliveryTest` 增加单订阅计划测试**

```java
    @Test
    void planForSubscriptionComputesQosRetainAndIdentifier() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId("shared");
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        Subscription subscription = subscription("$share/g/t", MqttQoS.AT_LEAST_ONCE,
                false, true, 7);

        SubscriptionDelivery.Delivery delivery = SubscriptionDelivery.planForSubscription(
                session, subscription, MqttQoS.EXACTLY_ONCE, true);

        assertEquals(MqttQoS.AT_LEAST_ONCE, delivery.qos());
        assertTrue(delivery.retain());
        assertEquals(Set.of(7), delivery.identifiers());
        assertTrue(delivery.packetId() > 0);

        session.setStatus(SessionStatus.OFFLINE);
        assertNull(SubscriptionDelivery.planForSubscription(
                session, subscription, MqttQoS.AT_LEAST_ONCE, false));
    }
```

补充 import：

```java
import static org.junit.jupiter.api.Assertions.assertNull;
```

- [x] **Step 2: 写 `SharedSubscriptionDispatcherTest`**

```java
package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.cluster.impl.DefaultClusterRegistry;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SharedSubscriptionDispatcherTest {

    @Test
    void roundRobinsLocalMembersAndSkipsOffline() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession first = session("c1", "$share/g/t", null);
        CapturingSession second = session("c2", "$share/g/t", null);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "t");
        registry.register(key, first);
        registry.register(key, second);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, null);

        MqttPublishMessage message = publish("t", false);
        try {
            assertEquals(1, dispatcher.dispatch(message, first, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false));
            assertEquals(1, dispatcher.dispatch(message, first, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false));

            assertEquals(1, first.written.size());
            assertEquals(1, second.written.size());

            first.setStatus(SessionStatus.OFFLINE);
            assertEquals(1, dispatcher.dispatch(message, first, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false));
            assertEquals(1, first.written.size());
            assertEquals(2, second.written.size());
        } finally {
            release(message, first, second);
        }
    }

    @Test
    void carriesSubscriptionIdentifierAndRetainAsPublished() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession session = session("c1", "$share/g/t", 9);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "t");
        registry.register(key, session);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, null);

        MqttPublishMessage message = publish("t", true);
        try {
            dispatcher.dispatch(message, session, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false);

            MqttPublishMessage outbound = (MqttPublishMessage) session.written.get(0);
            assertTrue(outbound.fixedHeader().isRetain());
            assertEquals(1, outbound.variableHeader().properties()
                    .getProperties(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()).size());
        } finally {
            release(message, session);
        }
    }

    @Test
    void clusteredFlagSuppressesSharedFanOut() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession session = session("c1", "$share/g/t", null);
        registry.register(new SharedSubscriptionRegistry.SharedKey("g", "t"), session);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, null);
        MqttPublishMessage message = publish("t", false);
        try {
            assertEquals(0, dispatcher.dispatch(message, session,
                    PublishProperties.fromPublish(message, System.currentTimeMillis()), null, true));
            assertTrue(session.written.isEmpty());
        } finally {
            release(message, session);
        }
    }

    @Test
    void choosesRemoteNodeAndSendsPublishShared() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                "g", "t/+", Set.of("ns:node-2")));
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, cluster, config);

        MqttPublishMessage message = publish("t/1", false);
        try {
            assertEquals(1, dispatcher.dispatch(message, null,
                    PublishProperties.fromPublish(message, System.currentTimeMillis()), null, false));

            assertEquals(1, cluster.spread.size());
            ClusterMessage clusterMessage = cluster.spread.get(0);
            assertEquals(ClusterMessage.ClusterEvent.PUBLISH_SHARED, clusterMessage.getClusterEvent());
            assertEquals("ns:node-2", clusterMessage.getTargetNode());
            HeapMqttMessage heap = (HeapMqttMessage) clusterMessage.getMessage();
            assertEquals("g", heap.getShareName());
            assertEquals("t/+", heap.getShareFilter());
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void localAndRemoteCandidatesAlternate() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                "g", "t/+", Set.of("ns:node-2")));
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession local = session("c1", "$share/g/t/+", null);
        registry.register(new SharedSubscriptionRegistry.SharedKey("g", "t/+"), local);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, cluster, config);

        MqttPublishMessage message = publish("t/1", false);
        try {
            dispatcher.dispatch(message, local, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false);
            dispatcher.dispatch(message, local, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false);

            assertEquals(1, local.written.size());
            assertEquals(1, cluster.spread.size());
        } finally {
            release(message, local);
        }
    }

    @Test
    void countMatchesIncludesLocalAndRemoteGroups() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                "h", "t/+", Set.of("ns:node-2")));
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession local = session("c1", "$share/g/t/+", null);
        registry.register(new SharedSubscriptionRegistry.SharedKey("g", "t/+"), local);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, cluster, config);

        assertEquals(2, dispatcher.countMatches("t/1"));
        local.setStatus(SessionStatus.OFFLINE);
        assertEquals(1, dispatcher.countMatches("t/1"));
    }

    private static SharedSubscriptionDispatcher dispatcher(
            SharedSubscriptionRegistry registry, ClusterRegistry cluster) {
        return dispatcher(registry, cluster, new MqttConfiguration());
    }

    private static SharedSubscriptionDispatcher dispatcher(
            SharedSubscriptionRegistry registry, ClusterRegistry cluster, MqttConfiguration config) {
        return new SharedSubscriptionDispatcher(config, cluster, registry);
    }

    private static MqttConfiguration clusterConfig() {
        String namespace = "shared-dispatcher-" + UUID.randomUUID();
        String node = "node-1";
        MqttConfiguration config = new MqttConfiguration();
        config.getClusterConfig().setEnabled(true);
        config.getClusterConfig().setNamespace(namespace);
        config.getClusterConfig().setNode(node);
        NamespaceContextHolder.get(namespace, node).setClusterScheduler(Schedulers.immediate());
        return config;
    }

    private static CapturingSession session(String clientId, String fullFilter, Integer sid) {
        CapturingSession session = new CapturingSession();
        session.setClientId(clientId);
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        session.putSubscription(new Subscription(fullFilter, MqttQoS.AT_LEAST_ONCE,
                false, true, MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, sid));
        return session;
    }

    private static MqttPublishMessage publish(String topic, boolean retain) {
        return MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE, retain, 1,
                topic, Unpooled.wrappedBuffer(new byte[]{1, 2, 3}), new MqttProperties());
    }

    private static void release(MqttPublishMessage source, CapturingSession... sessions) {
        MessageUtils.safeRelease(source);
        for (CapturingSession session : sessions) {
            for (MqttMessage message : session.written) {
                MessageUtils.safeRelease(message);
            }
        }
    }

    private static final class CapturingSession extends MqttSession {
        private final List<MqttMessage> written = new ArrayList<>();

        @Override
        public boolean write(MqttMessage mqttMessage, boolean retry) {
            written.add(mqttMessage);
            return true;
        }
    }

    private static final class RecordingCluster extends DefaultClusterRegistry {
        private final List<ClusterMessage> spread = new ArrayList<>();
        private List<ClusterRegistry.SharedRoute> routes = List.of();

        @Override
        public Mono<Void> spreadMessage(ClusterMessage clusterMessage) {
            spread.add(clusterMessage);
            return Mono.empty();
        }

        @Override
        public List<ClusterRegistry.SharedRoute> resolveSharedRoutes(String topic) {
            return routes;
        }
    }
}
```

- [x] **Step 3: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest='SubscriptionDeliveryTest,SharedSubscriptionDispatcherTest' test`

Expected: 编译失败，`planForSubscription` / `SharedSubscriptionDispatcher` 不存在。

- [x] **Step 4: 增加 `SubscriptionDelivery.planForSubscription`**

在 `SubscriptionDelivery` 中增加：

```java
    /**
     * 为单个订阅生成投递计划（共享订阅使用）。
     *
     * <p>仅接受 ONLINE 会话；No Local 已由共享订阅校验禁止，本方法不重复检查。</p>
     *
     * @param session       目标会话
     * @param subscription  会话索引中的订阅
     * @param publishQos    发布 QoS
     * @param publishRetain 发布 retain 标志
     * @return 投递计划；会话离线或报文标识耗尽时返回 {@code null}
     */
    public static Delivery planForSubscription(MqttSession session, Subscription subscription,
                                               MqttQoS publishQos, boolean publishRetain) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(subscription, "subscription");
        Objects.requireNonNull(publishQos, "publishQos");
        if (session.getStatus() != SessionStatus.ONLINE) {
            return null;
        }
        MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(publishQos.value(),
                subscription.getGrantedQos().value()));
        int packetId = 0;
        if (deliveryQos.value() > 0) {
            packetId = session.generateMessageId();
            if (packetId < 0) {
                log.warn("skip shared delivery to [{}]: no available packet ID",
                        session.getClientId());
                MetricsManagerHolder.get().recordDroppedMessage("packet_id_exhausted");
                return null;
            }
        }
        Integer identifier = subscription.getSubscriptionIdentifier();
        Set<Integer> identifiers = identifier == null
                ? Collections.emptySet() : Collections.singleton(identifier);
        Set<Integer> immutableIdentifiers =
                Collections.unmodifiableSet(new LinkedHashSet<>(identifiers));
        MqttProperties extraProperties = subscriptionIdentifiers(session, immutableIdentifiers);
        boolean retain = subscription.isRetainAsPublished() && publishRetain;
        return new Delivery(session, deliveryQos, retain, packetId, extraProperties,
                immutableIdentifiers);
    }
```

- [x] **Step 5: 实现 `SharedSubscriptionDispatcher`**

```java
package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry.Selection;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry.SharedKey;
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import plus.jmqx.broker.concurrent.SchedulerTasks;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 共享订阅选路与投递。
 *
 * <p>按 {@code (shareName, baseFilter)} 组选路：候选为本节点（存在在线成员时）与远程节点，
 * 使用每组独立的节点游标轮询；本地候选由注册表再轮询一个在线成员，远程候选发送定向
 * {@code PUBLISH_SHARED}。集群投递为 best-effort，失败只记录指标。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
@Slf4j
public final class SharedSubscriptionDispatcher {

    private static final Candidate LOCAL = new Candidate(true, null);

    private final MqttConfiguration config;
    private final ClusterRegistry clusterRegistry;
    private final SharedSubscriptionRegistry sharedRegistry;
    private final ConcurrentHashMap<SharedKey, AtomicInteger> nodeCursors = new ConcurrentHashMap<>();

    /**
     * 构造分发器。
     *
     * @param config          MQTT 配置，可空（非 MQTT 上下文/测试）
     * @param clusterRegistry 集群注册中心，可空
     * @param sharedRegistry  共享订阅注册表
     */
    public SharedSubscriptionDispatcher(MqttConfiguration config,
                                        ClusterRegistry clusterRegistry,
                                        SharedSubscriptionRegistry sharedRegistry) {
        this.config = config;
        this.clusterRegistry = clusterRegistry;
        this.sharedRegistry = Objects.requireNonNull(sharedRegistry, "sharedRegistry");
    }

    /**
     * 对发布主题执行共享选路与投递。
     *
     * @param message       发布消息
     * @param publisher     发布者会话，可空
     * @param properties    可持久化发布属性
     * @param expiryAtMillis 绝对过期时间，可空
     * @param clustered     是否为集群收到的普通 PUBLISH
     * @return 至少有一个候选的组数
     */
    public int dispatch(MqttPublishMessage message, MqttSession publisher,
                        PublishProperties properties, Long expiryAtMillis, boolean clustered) {
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(properties, "properties");
        if (clustered) {
            return 0;
        }
        String topic = message.variableHeader().topicName();
        Map<SharedKey, Set<String>> remote = remoteRoutes(topic);
        Set<SharedKey> keys = new LinkedHashSet<>(sharedRegistry.match(topic));
        keys.addAll(remote.keySet());
        int dispatched = 0;
        for (SharedKey key : keys) {
            List<Candidate> candidates = candidates(key, remote.get(key));
            if (candidates.isEmpty()) {
                continue;
            }
            int index = Math.floorMod(nodeCursor(key).getAndIncrement(), candidates.size());
            Candidate candidate = candidates.get(index);
            if (candidate.local()) {
                deliverLocal(key, message, properties, expiryAtMillis);
            } else {
                sendShared(key, candidate.nodeId(), message, publisher, properties);
            }
            dispatched++;
        }
        return dispatched;
    }

    /**
     * 统计匹配且至少有一个候选的组数（不选路、不发送）。
     *
     * @param topicName 发布主题
     * @return 组数
     */
    public int countMatches(String topicName) {
        Map<SharedKey, Set<String>> remote = remoteRoutes(topicName);
        Set<SharedKey> keys = new LinkedHashSet<>(sharedRegistry.match(topicName));
        keys.addAll(remote.keySet());
        int count = 0;
        for (SharedKey key : keys) {
            if (sharedRegistry.hasOnlineMember(key)
                    || !remote.getOrDefault(key, Set.of()).isEmpty()) {
                count++;
            }
        }
        return count;
    }

    /**
     * 在本地共享组成员中轮询一个在线成员并投递。
     *
     * @param key            共享组键
     * @param message        发布消息
     * @param properties     可持久化发布属性
     * @param expiryAtMillis 绝对过期时间，可空
     */
    public void deliverLocal(SharedKey key, MqttPublishMessage message,
                             PublishProperties properties, Long expiryAtMillis) {
        Selection selection = sharedRegistry.select(key);
        if (selection == null) {
            MetricsManagerHolder.get().recordDroppedMessage("shared_no_member");
            return;
        }
        SubscriptionDelivery.Delivery delivery = SubscriptionDelivery.planForSubscription(
                selection.session(), selection.subscription(),
                message.fixedHeader().qosLevel(), message.fixedHeader().isRetain());
        if (delivery == null) {
            if (selection.session().getStatus() != SessionStatus.ONLINE) {
                MetricsManagerHolder.get().recordDroppedMessage("shared_no_member");
            }
            return;
        }
        long now = System.currentTimeMillis();
        MqttPublishMessage outbound = MessageUtils.wrapPublishMessage(message, delivery.qos(),
                delivery.packetId(), selection.session().getProtocolVersion(), delivery.retain(),
                delivery.extraProperties(), expiryAtMillis, now);
        selection.session().write(outbound, delivery.qos().value() > 0);
    }

    private List<Candidate> candidates(SharedKey key, Set<String> remoteNodes) {
        List<Candidate> candidates = new ArrayList<>();
        if (sharedRegistry.hasOnlineMember(key)) {
            candidates.add(LOCAL);
        }
        if (remoteNodes != null && !remoteNodes.isEmpty()) {
            for (String node : new TreeSet<>(remoteNodes)) {
                candidates.add(new Candidate(false, node));
            }
        }
        return candidates;
    }

    private Map<SharedKey, Set<String>> remoteRoutes(String topic) {
        if (clusterRegistry == null || config == null) {
            return Map.of();
        }
        MqttConfiguration.ClusterConfig clusterConfig = config.getClusterConfig();
        if (clusterConfig == null || !clusterConfig.isEnabled()) {
            return Map.of();
        }
        List<ClusterRegistry.SharedRoute> routes = clusterRegistry.resolveSharedRoutes(topic);
        if (routes == null || routes.isEmpty()) {
            return Map.of();
        }
        Map<SharedKey, Set<String>> remote = new LinkedHashMap<>();
        String localNodeId = clusterConfig.getClusterId();
        for (ClusterRegistry.SharedRoute route : routes) {
            Set<String> nodes = new TreeSet<>(route.nodeIds());
            if (localNodeId != null) {
                nodes.remove(localNodeId);
            }
            if (!nodes.isEmpty()) {
                remote.put(new SharedKey(route.shareName(), route.filter()), nodes);
            }
        }
        return remote;
    }

    private AtomicInteger nodeCursor(SharedKey key) {
        return nodeCursors.computeIfAbsent(key, ignored -> new AtomicInteger());
    }

    private void sendShared(SharedKey key, String targetNode, MqttPublishMessage message,
                            MqttSession publisher, PublishProperties properties) {
        if (config == null || clusterRegistry == null) {
            return;
        }
        MqttConfiguration.ClusterConfig clusterConfig = config.getClusterConfig();
        if (clusterConfig == null || !clusterConfig.isEnabled()) {
            return;
        }
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(System.currentTimeMillis())
                .clientId(publisher == null ? null : publisher.getClientId())
                .message(JacksonUtil.dynamic(new String(
                        MessageUtils.copyReleaseByteBuf(message.payload()),
                        StandardCharsets.UTF_8)))
                .topic(message.variableHeader().topicName())
                .retain(message.fixedHeader().isRetain())
                .qos(message.fixedHeader().qosLevel().value())
                .properties(properties.withSubscriptionIdentifiers(List.of()))
                .shareName(key.shareName())
                .shareFilter(key.baseFilter())
                .build();
        ClusterMessage clusterMessage = new ClusterMessage(
                heap, ClusterMessage.ClusterEvent.PUBLISH_SHARED);
        clusterMessage.setTargetNode(targetNode);
        SchedulerTasks.subscribeOnCluster(
                NamespaceContextHolder.get(clusterConfig.getNamespace(), clusterConfig.getNode()),
                clusterRegistry.spreadPublishMessage(clusterMessage)).subscribe();
    }

    private record Candidate(boolean local, String nodeId) {
    }
}
```

- [x] **Step 6: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest='SubscriptionDeliveryTest,SharedSubscriptionDispatcherTest' test`

Expected: BUILD SUCCESS。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SubscriptionDelivery.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SharedSubscriptionDispatcher.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/SubscriptionDeliveryTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/SharedSubscriptionDispatcherTest.java
git commit -m "feat(v5): 增加共享订阅分发器"
```

---

## Task 6: 上下文注入与会话销毁清理

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/AbstractReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`
- Test fakes: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java`、`jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/benchmark/DispatcherBenchmarkTest.java`

- [x] **Step 1: 写会话销毁测试**

在 `DefaultSessionManagerTest` 增加：

```java
    @Test
    void destroyRemovesSharedMembership() {
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        }, shared);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "t/+");
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection,
                    request("c-shared-destroy", false, 30)).session();
            session.setStatus(SessionStatus.ONLINE);
            session.putSubscription(new Subscription("$share/g/t/+", MqttQoS.AT_LEAST_ONCE,
                    false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
            shared.register(key, session);

            manager.destroy(session, SessionManager.DestroyReason.EXPIRED);

            assertFalse(shared.hasMembers(key));
        } finally {
            manager.shutdown();
        }
    }
```

补充 import：

```java
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest#destroyRemovesSharedMembership test`

Expected: 编译失败，构造器与注册表类型不存在。

- [x] **Step 3: 扩展 `ReceiveContext`**

增加 import：

```java
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
```

在 `getTopicRegistry()` 后增加：

```java
    /**
     * 共享订阅注册表
     *
     * @return 共享订阅注册表
     */
    SharedSubscriptionRegistry getSharedSubscriptionRegistry();

    /**
     * 共享订阅分发器
     *
     * @return 共享订阅分发器
     */
    SharedSubscriptionDispatcher getSharedSubscriptionDispatcher();
```

- [x] **Step 4: 扩展 `AbstractReceiveContext`**

增加 import：

```java
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
```

增加字段：

```java
    /**
     * 共享订阅注册表
     */
    private final SharedSubscriptionRegistry   sharedSubscriptionRegistry;
    /**
     * 共享订阅分发器
     */
    private final SharedSubscriptionDispatcher sharedSubscriptionDispatcher;
```

构造器中在 `this.topicRegistry = topicRegistry();` 之后增加：

```java
        this.sharedSubscriptionRegistry = new DefaultSharedSubscriptionRegistry();
        this.sharedSubscriptionDispatcher = new SharedSubscriptionDispatcher(
                configuration instanceof MqttConfiguration mqttConfiguration ? mqttConfiguration : null,
                this.clusterRegistry, this.sharedSubscriptionRegistry);
```

`sessionManager()` 改为：

```java
        return new DefaultSessionManager(mqttConfiguration, sessionRegistry, topicRegistry,
                messageRegistry, clusterRegistry, session -> {
                    eventRegistry.registry(Event.CLOSE, session, null, this);
                    dispatch(dispatcher -> dispatcher.onConnectionLost(ConnectionLostMessage.builder()
                                    .clientId(session.getClientId())
                                    .username(session.getUsername())
                                    .status(SessionStatus.OFFLINE)
                                    .build())
                            .subscribeOn(contextHolder().getDispatchScheduler())
                            .subscribe());
                }, sharedSubscriptionRegistry, sharedSubscriptionDispatcher);
```

- [x] **Step 5: 修改 `DefaultSessionManager` 构造器与销毁逻辑**

增加 import：

```java
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
```

增加字段：

```java
    private final SharedSubscriptionRegistry   sharedRegistry;
    private final SharedSubscriptionDispatcher sharedDispatcher;
```

将原 6 参数构造器替换为三个构造器：

```java
    public DefaultSessionManager(MqttConfiguration config, SessionRegistry sessionRegistry,
                                 TopicRegistry topicRegistry, MessageRegistry messageRegistry,
                                 ClusterRegistry clusterRegistry, SessionEventSink eventSink) {
        this(config, sessionRegistry, topicRegistry, messageRegistry, clusterRegistry, eventSink,
                new DefaultSharedSubscriptionRegistry());
    }

    public DefaultSessionManager(MqttConfiguration config, SessionRegistry sessionRegistry,
                                 TopicRegistry topicRegistry, MessageRegistry messageRegistry,
                                 ClusterRegistry clusterRegistry, SessionEventSink eventSink,
                                 SharedSubscriptionRegistry sharedRegistry) {
        this(config, sessionRegistry, topicRegistry, messageRegistry, clusterRegistry, eventSink,
                sharedRegistry,
                new SharedSubscriptionDispatcher(config, clusterRegistry, sharedRegistry));
    }

    public DefaultSessionManager(MqttConfiguration config, SessionRegistry sessionRegistry,
                                 TopicRegistry topicRegistry, MessageRegistry messageRegistry,
                                 ClusterRegistry clusterRegistry, SessionEventSink eventSink,
                                 SharedSubscriptionRegistry sharedRegistry,
                                 SharedSubscriptionDispatcher sharedDispatcher) {
        this.config = config;
        this.sessionRegistry = sessionRegistry;
        this.topicRegistry = topicRegistry;
        this.messageRegistry = messageRegistry;
        this.clusterRegistry = clusterRegistry;
        this.eventSink = eventSink;
        this.sharedRegistry = sharedRegistry;
        this.sharedDispatcher = sharedDispatcher;
        this.expiryQueue = new ExpiryQueue(
                config.getSessionExpirySweepIntervalMillis() == null ? 1000L : config.getSessionExpirySweepIntervalMillis(),
                config.getMaxExpiryTasksPerTick() == null ? 10000 : config.getMaxExpiryTasksPerTick());
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new ReentrantLock();
        }
    }
```

`destroyInternal` 中将：

```java
        Set<String> topicFilters = session.subscriptionFilters();
        topicRegistry.clear(session);
        session.clearSubscriptions();
        if (registered) {
            topicFilters.forEach(this::clusterUnsubscribe);
```

改为：

```java
        Set<String> topicFilters = session.subscriptionFilters();
        topicRegistry.clear(session);
        sharedRegistry.removeSession(session);
        session.clearSubscriptions();
        if (registered) {
            topicFilters.forEach(this::clusterUnsubscribeIfNeeded);
```

增加方法：

```java
    /**
     * 按 filter 类型决定是否发送集群退订。
     * <p>
     * 共享 filter 仅在本节点已无成员时退订；普通 filter 保持既有行为。
     *
     * @param topicFilter 完整主题过滤器
     */
    private void clusterUnsubscribeIfNeeded(String topicFilter) {
        SharedTopicFilter.Status status = SharedTopicFilter.status(topicFilter);
        if (status == SharedTopicFilter.Status.INVALID) {
            return;
        }
        if (status == SharedTopicFilter.Status.SHARED) {
            SharedTopicFilter.Parsed parsed = SharedTopicFilter.parse(topicFilter);
            if (parsed != null && sharedRegistry.hasMembers(
                    new SharedSubscriptionRegistry.SharedKey(
                            parsed.shareName(), parsed.baseFilter()))) {
                return;
            }
        }
        clusterUnsubscribe(topicFilter);
    }
```

- [x] **Step 6: 修正 `DefaultTopicRegistry` 的未知 filter 移除**

`clear(session)` 会遍历会话索引中的共享 filter，但共享 filter 从未写入普通树。将
`DefaultTopicRegistry.removeSubscribeTopic` 从 `computeIfAbsent` 改为 `get`，避免为未知
filter 创建空集合：

```java
    @Override
    public void removeSubscribeTopic(SubscribeTopic subscribeTopic) {
        if (subscribeTopic.getTopicFilter().contains(SINGLE_SYMBOL)
                || subscribeTopic.getTopicFilter().contains(MULTI_SYMBOL)) {
            treeTopicFilter.removeSubscribeTopic(subscribeTopic);
        } else {
            Set<SubscribeTopic> channels = topicChannels.get(subscribeTopic.getTopicFilter());
            if (channels != null) {
                channels.remove(subscribeTopic);
            }
        }
    }
```

> 该改动不改变可见行为，仅为清理共享 filter 经过 `clear(session)` 时的空集合残留；无需新增测试。

- [x] **Step 7: 更新测试替身**

`PublishProcessorTest.TestContext`：

```java
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
```

增加字段与构造器初始化：

```java
        private final SharedSubscriptionRegistry sharedSubscriptionRegistry =
                new DefaultSharedSubscriptionRegistry();
        private final SharedSubscriptionDispatcher sharedSubscriptionDispatcher;

        private TestContext(boolean aclAllowed, boolean clusterEnabled) {
            this.namespace = "test-ns-" + UUID.randomUUID();
            this.node = "test-node-" + UUID.randomUUID();
            this.config = new MqttConfiguration();
            config.getClusterConfig().setEnabled(clusterEnabled);
            config.getClusterConfig().setNamespace(namespace);
            config.getClusterConfig().setNode(node);
            this.aclExecutor = new AclExecutor(new AclManager() {
                @Override
                public boolean check(MqttSession session, String topic, AclAction action) {
                    return aclAllowed;
                }

                @Override
                public boolean requiresOffload() {
                    return false;
                }
            }, config);
            this.sharedSubscriptionDispatcher = new SharedSubscriptionDispatcher(
                    config, clusterRegistry, sharedSubscriptionRegistry);
            ContextHolder holder = NamespaceContextHolder.get(namespace, node);
            holder.setDispatchScheduler(Schedulers.immediate());
            holder.setClusterScheduler(Schedulers.immediate());
        }
```

增加 getter：

```java
        @Override
        public SharedSubscriptionRegistry getSharedSubscriptionRegistry() {
            return sharedSubscriptionRegistry;
        }

        @Override
        public SharedSubscriptionDispatcher getSharedSubscriptionDispatcher() {
            return sharedSubscriptionDispatcher;
        }
```

`RejectingContext` 与 `DispatcherBenchmarkTest.NoopReceiveContext` 同样增加：

```java
        private final SharedSubscriptionRegistry sharedSubscriptionRegistry =
                new DefaultSharedSubscriptionRegistry();
        private final SharedSubscriptionDispatcher sharedSubscriptionDispatcher =
                new SharedSubscriptionDispatcher(null, null, sharedSubscriptionRegistry);

        @Override
        public SharedSubscriptionRegistry getSharedSubscriptionRegistry() {
            return sharedSubscriptionRegistry;
        }

        @Override
        public SharedSubscriptionDispatcher getSharedSubscriptionDispatcher() {
            return sharedSubscriptionDispatcher;
        }
```

- [x] **Step 8: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest='DefaultSessionManagerTest,PublishProcessorTest,DispatcherBenchmarkTest' test`

Expected: BUILD SUCCESS。

- [x] **Step 9: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ReceiveContext.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/AbstractReceiveContext.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/benchmark/DispatcherBenchmarkTest.java
git commit -m "feat(v5): 注入共享订阅注册表并清理会话成员"
```

---

## Task 7: SUBSCRIBE 解析、ACL 与注册

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessorTest.java`

- [x] **Step 1: 写失败测试**

在 `SubscribeProcessorTest` 增加：

```java
    @Test
    void invalidSharedFilterReturnsTopicFilterInvalid() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        AclManager aclManager = (s, t, a) -> true;
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("$share/g/", MqttQoS.AT_MOST_ONCE),
                new MqttTopicSubscription("ok/topic", MqttQoS.AT_MOST_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, 0, Set.of(), -121, 2, null);

        assertEquals(List.of(0x8F, 0), result.reasonCodes());
        assertEquals(1, result.granted().size());
        assertEquals("ok/topic", result.granted().get(0).topic().getTopicFilter());
    }

    @Test
    void sharedSubscriptionChecksAclAgainstBaseFilterAndKeepsParsed() {
        SubscribeProcessor processor = new SubscribeProcessor();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        List<String> checked = new ArrayList<>();
        AclManager aclManager = (s, t, a) -> {
            checked.add(t);
            return true;
        };
        List<MqttTopicSubscription> subscriptions = List.of(
                new MqttTopicSubscription("$share/g/sensor/+", MqttQoS.AT_MOST_ONCE),
                new MqttTopicSubscription("sensor/+", MqttQoS.AT_MOST_ONCE));

        SubscribeProcessor.SubscribeAclResult result = processor.evaluateSubscriptions(
                aclManager, session, subscriptions, 0, 0, Set.of(), -121, 2, null);

        assertEquals(List.of("sensor/+", "sensor/+"), checked);
        assertEquals(2, result.granted().size());
        assertEquals("g", result.granted().get(0).shared().shareName());
        assertEquals("sensor/+", result.granted().get(0).shared().baseFilter());
        assertNull(result.granted().get(1).shared());
    }

    @Test
    void detectsNoLocalOnSharedSubscriptionOnly() {
        MqttSubscriptionOption noLocal = new MqttSubscriptionOption(
                MqttQoS.AT_LEAST_ONCE, true, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE);
        assertTrue(SubscribeProcessor.hasSharedNoLocal(List.of(
                new MqttTopicSubscription("$share/g/t", noLocal))));
        assertFalse(SubscribeProcessor.hasSharedNoLocal(List.of(
                new MqttTopicSubscription("t", noLocal))));
        assertFalse(SubscribeProcessor.hasSharedNoLocal(List.of(
                new MqttTopicSubscription("$share/g/t", MqttSubscriptionOption.onlyFromQos(
                        MqttQoS.AT_LEAST_ONCE)))));
    }

    @Test
    void sharedSubscriptionRollbackRestoresRegistryMember() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setStatus(SessionStatus.ONLINE);
        TopicRegistry registry = new DefaultTopicRegistry();
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "a/b");
        Subscription old = new Subscription("$share/g/a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription attempted = new Subscription("$share/g/a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        session.putSubscription(old);
        shared.register(key, session);
        Map<String, Subscription> previous = new HashMap<>();
        previous.put("$share/g/a/b", session.putSubscription(attempted));
        shared.unregister(key, session);
        shared.register(key, session);

        SubscribeProcessor.rollbackSubscribe(session, registry, shared,
                List.of(new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("$share/g/a/b", MqttQoS.AT_LEAST_ONCE, session),
                        attempted, false,
                        new SharedTopicFilter.Parsed("g", "a/b"))), previous);

        assertSame(old, session.getSubscription("$share/g/a/b"));
        assertTrue(shared.hasMembers(key));
        assertSame(old, shared.select(key).subscription());
    }
```

补充 import：

```java
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
import java.util.ArrayList;
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=SubscribeProcessorTest test`

Expected: 编译失败，`hasSharedNoLocal` / `shared()` / 4 参数 `GrantedSubscription` 不存在。

- [x] **Step 3: 修改 `SubscribeProcessor`**

增加 import：

```java
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry.SharedKey;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
```

在 `process` 的 `ParsedIdentifier` 非法分支之后、`Set<String> existingFilters = ...` 之前增加：

```java
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                && hasSharedNoLocal(subscriptions)) {
            MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
            MqttConnection source = session.getMqttConnection();
            if (source != null) {
                byte reasonCode = MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue();
                MqttProperties diagnostics = ReasonProperties.buildAlways(
                        session.getProtocolVersion(), reasonCode & 0xFF,
                        context.getConfiguration());
                source.closeWithDisconnect(reasonCode, diagnostics);
            }
            log.warn("shared subscription with No Local from [{}], messageId={}",
                    session.getClientId(), messageId);
            return;
        }
```

增加静态方法：

```java
    /**
     * 判断 SUBSCRIBE 是否包含 No Local=1 的共享订阅。
     *
     * @param subscriptions 订阅列表
     * @return 是否包含
     */
    static boolean hasSharedNoLocal(List<MqttTopicSubscription> subscriptions) {
        for (MqttTopicSubscription subscription : subscriptions) {
            if (SharedTopicFilter.status(subscription.topicFilter())
                    == SharedTopicFilter.Status.SHARED
                    && subscription.option().isNoLocal()) {
                return true;
            }
        }
        return false;
    }
```

将 `evaluateSubscriptions` 的循环改为：

```java
        for (MqttTopicSubscription subscription : subscriptions) {
            String filter = subscription.topicFilter();
            SharedTopicFilter.Status sharedStatus = SharedTopicFilter.status(filter);
            if (sharedStatus == SharedTopicFilter.Status.INVALID) {
                MetricsManagerHolder.get().recordDroppedMessage("shared_subscription_invalid");
                // v5 使用 Topic Filter Invalid；v3 无 0x8F，回退为既有拒绝码 0x80
                reasonCodes.add(mqtt5
                        ? (MqttReasonCodes.SubAck.TOPIC_FILTER_INVALID.byteValue() & 0xFF)
                        : (denyReasonCode & 0xFF));
                continue;
            }
            SharedTopicFilter.Parsed shared = sharedStatus == SharedTopicFilter.Status.SHARED
                    ? SharedTopicFilter.parse(filter) : null;
            // 同一报文内重复 filter 只按一次计入配额，但仍需处理后续替换
            boolean newForQuota = !existingFilters.contains(filter) && !admittedThisPacket.contains(filter);
            if (newForQuota && subscriptionLimit > 0 && existingTopicCount + addedCount >= subscriptionLimit) {
                log.warn("max subscriptions ({}) reached for [{}]", subscriptionLimit, session.getClientId());
                reasonCodes.add(denyReasonCode);
                continue;
            }
            int granted = grantedQos(subscription.qualityOfService().value(), maximumQos);
            SubscribeTopic topic = new SubscribeTopic(filter, MqttQoS.valueOf(granted), session);
            String aclFilter = shared == null ? filter : shared.baseFilter();
            if (aclManager.check(session, aclFilter, AclAction.SUBSCRIBE)) {
                // v3 不解析订阅选项，强制使用协议默认值，避免继承 option 中的 v5 位
                MqttSubscriptionOption option = mqtt5
                        ? subscription.option()
                        : MqttSubscriptionOption.onlyFromQos(MqttQoS.valueOf(granted));
                Subscription entry = new Subscription(filter, MqttQoS.valueOf(granted),
                        option.isNoLocal(), option.isRetainAsPublished(), option.retainHandling(),
                        subscriptionIdentifier);
                grantedSubscriptions.add(new GrantedSubscription(topic, entry, newForQuota, shared));
                if (newForQuota) {
                    addedCount++;
                    admittedThisPacket.add(filter);
                }
                reasonCodes.add(granted);
            } else {
                reasonCodes.add(denyReasonCode);
            }
        }
```

将 `GrantedSubscription` record 改为：

```java
    record GrantedSubscription(SubscribeTopic topic, Subscription subscription,
                               boolean newForQuota, SharedTopicFilter.Parsed shared) {
        GrantedSubscription(SubscribeTopic topic, Subscription subscription, boolean newForQuota) {
            this(topic, subscription, newForQuota, null);
        }
    }
```

- [x] **Step 4: 修改 `applySubscribeResult` 与回滚**

在 `applySubscribeResult` 开头增加：

```java
        SharedSubscriptionRegistry sharedRegistry = context.getSharedSubscriptionRegistry();
```

将注册循环中的：

```java
                Subscription old = session.putSubscription(entry.subscription());
                if (!previous.containsKey(filter)) {
                    previous.put(filter, old);
                }
                topicRegistry.registrySubscribeTopic(entry.topic());
```

改为：

```java
                Subscription old = session.putSubscription(entry.subscription());
                if (!previous.containsKey(filter)) {
                    previous.put(filter, old);
                }
                if (entry.shared() == null) {
                    topicRegistry.registrySubscribeTopic(entry.topic());
                } else {
                    sharedRegistry.register(new SharedKey(
                            entry.shared().shareName(), entry.shared().baseFilter()), session);
                }
```

将回滚调用：

```java
                rollbackSubscribe(session, topicRegistry, granted, previous);
```

改为：

```java
                rollbackSubscribe(session, topicRegistry, sharedRegistry, granted, previous);
```

将 retained 计划调用：

```java
            List<RetainedDelivery> retained = planRetained(messageRegistry, granted, newFilters);
```

改为：

```java
            List<GrantedSubscription> retainedGranted = granted.stream()
                    .filter(entry -> entry.shared() == null)
                    .toList();
            List<RetainedDelivery> retained = planRetained(
                    messageRegistry, retainedGranted, newFilters);
```

将 `rollbackSubscribe` 替换为两个重载：

```java
    /**
     * 兼容旧测试的普通订阅回滚入口。
     *
     * @param session       会话
     * @param topicRegistry 主题注册中心
     * @param granted       本次授予
     * @param previous      旧订阅
     */
    static void rollbackSubscribe(MqttSession session, TopicRegistry topicRegistry,
                                  List<GrantedSubscription> granted,
                                  Map<String, Subscription> previous) {
        rollbackSubscribe(session, topicRegistry, new DefaultSharedSubscriptionRegistry(),
                granted, previous);
    }

    /**
     * 订阅应用失败时补偿回滚会话索引、普通 registry 与共享注册表。
     *
     * @param session        会话
     * @param topicRegistry  主题注册中心
     * @param sharedRegistry 共享订阅注册表
     * @param granted        本次授予
     * @param previous       各 filter 在本次写入前的旧订阅
     */
    static void rollbackSubscribe(MqttSession session, TopicRegistry topicRegistry,
                                  SharedSubscriptionRegistry sharedRegistry,
                                  List<GrantedSubscription> granted,
                                  Map<String, Subscription> previous) {
        boolean destroyed = session.getStatus() == SessionStatus.DESTROYED;
        for (GrantedSubscription entry : granted) {
            String filter = entry.topic().getTopicFilter();
            Subscription current = session.getSubscription(filter);
            if (current != entry.subscription()) {
                continue;
            }
            Subscription old = previous.get(filter);
            if (!destroyed && old != null) {
                if (entry.shared() == null) {
                    topicRegistry.removeSubscribeTopic(entry.topic());
                    topicRegistry.registrySubscribeTopic(
                            new SubscribeTopic(filter, old.getGrantedQos(), session));
                } else {
                    SharedKey key = new SharedKey(
                            entry.shared().shareName(), entry.shared().baseFilter());
                    sharedRegistry.unregister(key, session);
                    session.putSubscription(old);
                    sharedRegistry.register(key, session);
                    continue;
                }
                session.putSubscription(old);
                continue;
            }
            if (entry.shared() == null) {
                topicRegistry.removeSubscribeTopic(entry.topic());
            } else {
                sharedRegistry.unregister(new SharedKey(
                        entry.shared().shareName(), entry.shared().baseFilter()), session);
            }
            session.removeSubscription(filter);
        }
    }
```

- [x] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=SubscribeProcessorTest test`

Expected: BUILD SUCCESS。

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessorTest.java
git commit -m "feat(v5): 接入共享订阅 SUBSCRIBE 流程"
```

---

## Task 8: UNSUBSCRIBE 共享退订

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessorTest.java`

- [x] **Step 1: 写失败测试**

在 `UnsubscribeProcessorTest` 增加：

```java
    @Test
    void removesSharedMemberAndSkipsClusterUntilLastMember() {
        MqttSession first = MqttConnection.init(null, null).currentSession();
        first.setClientId("s1");
        first.setStatus(SessionStatus.ONLINE);
        MqttSession second = MqttConnection.init(null, null).currentSession();
        second.setClientId("s2");
        second.setStatus(SessionStatus.ONLINE);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "a/b");
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        first.putSubscription(new Subscription("$share/g/a/b", MqttQoS.AT_LEAST_ONCE,
                false, false,
                io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
                        .SEND_AT_SUBSCRIBE, null));
        second.putSubscription(new Subscription("$share/g/a/b", MqttQoS.AT_LEAST_ONCE,
                false, false,
                io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
                        .SEND_AT_SUBSCRIBE, null));
        shared.register(key, first);
        shared.register(key, second);

        assertFalse(UnsubscribeProcessor.shouldUnsubscribeCluster("$share/g/a/b", shared));
        List<Integer> codes = UnsubscribeProcessor.removeSubscriptions(first,
                new DefaultTopicRegistry(), shared, List.of("$share/g/a/b"));
        assertEquals(List.of(0x00), codes);
        assertTrue(shared.hasMembers(key));
        assertFalse(UnsubscribeProcessor.shouldUnsubscribeCluster("$share/g/a/b", shared));

        UnsubscribeProcessor.removeSubscriptions(second,
                new DefaultTopicRegistry(), shared, List.of("$share/g/a/b"));
        assertFalse(shared.hasMembers(key));
        assertTrue(UnsubscribeProcessor.shouldUnsubscribeCluster("$share/g/a/b", shared));
    }
```

补充 import：

```java
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import static org.junit.jupiter.api.Assertions.assertFalse;
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=UnsubscribeProcessorTest test`

Expected: 编译失败。

- [x] **Step 3: 修改 `UnsubscribeProcessor`**

增加 import：

```java
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry.SharedKey;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
```

`process` 中改为：

```java
        SharedSubscriptionRegistry sharedRegistry = context.getSharedSubscriptionRegistry();
        List<Integer> reasonCodes = removeSubscriptions(session, topicRegistry, sharedRegistry, topics);
        for (int i = 0; i < topics.size(); i++) {
            String filter = topics.get(i);
            if (reasonCodes.get(i) == MqttReasonCodes.UnsubAck.SUCCESS.byteValue()
                    && shouldUnsubscribeCluster(filter, sharedRegistry)) {
                clusterUnsubscribe(context, filter);
            }
        }
```

将 `removeSubscriptions` 替换为：

```java
    /**
     * 兼容旧测试的退订入口。
     *
     * @param session       会话
     * @param topicRegistry 主题注册中心
     * @param topics        filter 列表
     * @return 原因码列表
     */
    static List<Integer> removeSubscriptions(MqttSession session, TopicRegistry topicRegistry,
                                             List<String> topics) {
        return removeSubscriptions(session, topicRegistry,
                new DefaultSharedSubscriptionRegistry(), topics);
    }

    /**
     * 删除订阅并返回 per-filter 原因码。
     *
     * @param session        会话
     * @param topicRegistry  主题注册中心，可空
     * @param sharedRegistry 共享订阅注册表，可空
     * @param topics         filter 列表
     * @return 原因码列表，顺序与 topics 一致
     */
    static List<Integer> removeSubscriptions(MqttSession session, TopicRegistry topicRegistry,
                                             SharedSubscriptionRegistry sharedRegistry,
                                             List<String> topics) {
        List<Integer> reasonCodes = new ArrayList<>(topics.size());
        for (String filter : topics) {
            SharedTopicFilter.Status status = SharedTopicFilter.status(filter);
            if (status == SharedTopicFilter.Status.SHARED) {
                SharedTopicFilter.Parsed parsed = SharedTopicFilter.parse(filter);
                if (parsed != null && sharedRegistry != null) {
                    sharedRegistry.unregister(new SharedKey(
                            parsed.shareName(), parsed.baseFilter()), session);
                }
            } else if (status == SharedTopicFilter.Status.NOT_SHARED && topicRegistry != null) {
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

    /**
     * 判断退订后是否需要同步集群路由。
     *
     * @param filter        完整 filter
     * @param sharedRegistry 共享订阅注册表
     * @return 是否需要发送集群退订
     */
    static boolean shouldUnsubscribeCluster(String filter,
                                            SharedSubscriptionRegistry sharedRegistry) {
        SharedTopicFilter.Status status = SharedTopicFilter.status(filter);
        if (status == SharedTopicFilter.Status.INVALID) {
            return false;
        }
        if (status == SharedTopicFilter.Status.NOT_SHARED) {
            return true;
        }
        SharedTopicFilter.Parsed parsed = SharedTopicFilter.parse(filter);
        return parsed == null || sharedRegistry == null
                || !sharedRegistry.hasMembers(new SharedKey(
                        parsed.shareName(), parsed.baseFilter()));
    }
```

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=UnsubscribeProcessorTest test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/UnsubscribeProcessorTest.java
git commit -m "feat(v5): 接入共享订阅 UNSUBSCRIBE 流程"
```

---

## Task 9: PUBLISH 本地共享扇出与目标节点投递

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java`

- [x] **Step 1: 写失败测试**

在 `PublishProcessorTest` 增加：

```java
    @Test
    void sharedOnlyMatchYieldsSuccessPubAck() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = v5Connection(channel);
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-1", "$share/g/t/shared");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/shared"), shared);
        MqttPublishMessage message = publish(MqttQoS.AT_LEAST_ONCE, 7, "t/shared", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setConnection(connection);
        try {
            context.processor().process(wrapper, connection.currentSession(), view(context));

            MqttPubReplyMessageVariableHeader header = pubReply(
                    outbound(channel), MqttMessageType.PUBACK);
            assertEquals(MqttReasonCodes.PubAck.SUCCESS.byteValue() & 0xFF,
                    header.reasonCode() & 0xFF);
            assertEquals(1, shared.written().size());
        } finally {
            MessageUtils.safeRelease(message);
            shared.releaseWritten();
            channel.finishAndReleaseAll();
            context.close();
        }
    }

    @Test
    void sharedTargetMessageDeliversOnlyToSharedMember() {
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-2", "$share/g/t/target");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/target"), shared);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0, "t/target", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), true);
        wrapper.setSharedGroup(new SharedGroup("g", "t/target"));
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));

            assertEquals(1, shared.written().size());
            assertTrue(context.clusterRegistry().spread.isEmpty());
            assertEquals(0, context.publishedCount());
        } finally {
            MessageUtils.safeRelease(message);
            shared.releaseWritten();
            context.close();
        }
    }

    @Test
    void directedPublishDoesNotFanOutToSharedMembers() {
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-3", "$share/g/t/directed");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/directed"), shared);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0, "t/directed", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), false);
        wrapper.setClientId("target-device");
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));
            assertTrue(shared.written().isEmpty());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }

    @Test
    void clusterOriginatedNormalPublishDoesNotDispatchShared() {
        TestContext context = new TestContext(true);
        CapturingSession shared = sharedSession("shared-4", "$share/g/t/cluster");
        context.getSharedSubscriptionRegistry().register(
                new SharedSubscriptionRegistry.SharedKey("g", "t/cluster"), shared);
        MqttPublishMessage message = publish(MqttQoS.AT_MOST_ONCE, 0, "t/cluster", false);
        MessageWrapper<MqttPublishMessage> wrapper = new MessageWrapper<>(
                message, System.currentTimeMillis(), true);
        try {
            context.processor().process(wrapper, ClusterSession.DEFAULT_CLUSTER_SESSION, view(context));
            assertTrue(shared.written().isEmpty());
            assertEquals(0, context.publishedCount());
        } finally {
            MessageUtils.safeRelease(message);
            context.close();
        }
    }
```

增加测试替身：

```java
    private static CapturingSession sharedSession(String clientId, String fullFilter) {
        CapturingSession session = new CapturingSession();
        session.setClientId(clientId);
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        session.putSubscription(new plus.jmqx.broker.mqtt.topic.Subscription(
                fullFilter, MqttQoS.AT_LEAST_ONCE, false, false,
                io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
                        .SEND_AT_SUBSCRIBE, null));
        return session;
    }

    private static final class CapturingSession extends MqttSession {
        private final List<MqttMessage> written = new ArrayList<>();

        @Override
        public boolean write(MqttMessage mqttMessage, boolean retry) {
            written.add(mqttMessage);
            return true;
        }

        private List<MqttMessage> written() {
            return written;
        }

        private void releaseWritten() {
            for (MqttMessage message : written) {
                MessageUtils.safeRelease(message);
            }
            written.clear();
        }
    }
```

补充 import：

```java
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.message.SharedGroup;
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest test`

Expected: 新增断言失败（共享成员未收到、PUBACK 为 0x10）。

- [x] **Step 3: 修改 `PublishProcessor.processAuthorized`**

在 `if (Boolean.TRUE.equals(session.getIsCluster())) {` 分支开头增加：

```java
            if (wrapper.getSharedGroup() != null) {
                context.getSharedSubscriptionDispatcher().deliverLocal(
                        wrapper.getSharedGroup().key(), message, publishProperties, expiryAtMillis);
                return;
            }
```

在该分支的 `spreadCluster(...)` 之后、`send(topics, null, ...)` 之前增加：

```java
            if (!Boolean.TRUE.equals(wrapper.getClustered())) {
                context.getSharedSubscriptionDispatcher().dispatch(
                        message, session, publishProperties, expiryAtMillis, false);
            }
```

QoS1 分支改为：

```java
            case AT_LEAST_ONCE:
                acceptPublish(wrapper, message, session, context, publishProperties);
                spreadCluster(wrapper, message, session, context, publishProperties);
                // 恢复 3c3c2f2 之前的行为：先完成扇出，再回 PUBACK；
                // 与 EMQX 等 Broker 的"路由后确认"语义一致，避免 ACK 先于消息路由。
                send(topics, session.getClientId(),
                        message, messageRegistry, publishProperties, expiryAtMillis);
                int sharedGroupCount = context.getSharedSubscriptionDispatcher().dispatch(
                        message, session, publishProperties, expiryAtMillis, false);
                session.write(publishReply(session, qos, header.packetId(),
                        publishSuccessReasonCode(topics.size() + sharedGroupCount),
                        MqttProperties.NO_PROPERTIES), false);
                releaseInbound(source, qos, header.packetId());
                return;
```

QoS2 分支在 `acceptPublish`/`spreadCluster` 之后、PUBREC 之前增加：

```java
                int sharedMatchCount = context.getSharedSubscriptionDispatcher()
                        .countMatches(header.topicName());
```

并将 PUBREC 的 reason code 改为：

```java
                session.write(publishReply(session, qos, header.packetId(),
                        publishSuccessReasonCode(topics.size() + sharedMatchCount),
                        MqttProperties.NO_PROPERTIES), false);
```

QoS0 分支改为：

```java
            default:
                acceptPublish(wrapper, message, session, context, publishProperties);
                spreadCluster(wrapper, message, session, context, publishProperties);
                send(topics, session.getClientId(),
                        message, messageRegistry, publishProperties, expiryAtMillis);
                context.getSharedSubscriptionDispatcher().dispatch(
                        message, session, publishProperties, expiryAtMillis, false);
                return;
```

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java
git commit -m "feat(v5): 接入共享订阅 PUBLISH 扇出"
```

---

## Task 10: QoS2 PUBREL 扇出与 Will 共享投递

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`

- [x] **Step 1: 写 Will 共享投递测试**

在 `DefaultSessionManagerTest` 增加：

```java
    @Test
    void publishWillDispatchesToSharedMember() {
        MqttConfiguration config = config();
        config.setSessionExpirySweepIntervalMillis(60_000L);
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "w/shared");
        SharedSubscriptionDispatcher dispatcher =
                new SharedSubscriptionDispatcher(config, null, shared);
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        }, shared, dispatcher);
        List<MqttMessage> captured = new ArrayList<>();
        MqttSession subscriber = new MqttSession() {
            @Override
            public boolean write(MqttMessage message, boolean retry) {
                captured.add(message);
                return true;
            }
        };
        subscriber.setClientId("shared-will-sub");
        subscriber.setStatus(SessionStatus.ONLINE);
        subscriber.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        subscriber.putSubscription(new Subscription("$share/g/w/shared", MqttQoS.AT_MOST_ONCE,
                false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        shared.register(key, subscriber);
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection,
                    request("c-shared-will", false, 0)).session();
            session.setWill(MqttSession.Will.builder()
                    .willTopic("w/shared")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE)
                    .build());

            manager.detach(connection);

            assertEquals(1, captured.size());
            MqttPublishMessage publish = (MqttPublishMessage) captured.get(0);
            assertEquals("w/shared", publish.variableHeader().topicName());
            assertEquals(1, publish.payload().readableBytes());
            MessageUtils.safeRelease(publish);
        } finally {
            manager.shutdown();
        }
    }
```

补充 import：

```java
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest#publishWillDispatchesToSharedMember test`

Expected: 共享成员未收到 Will，`captured` 为空。

- [x] **Step 3: 修改 `publishWill`**

将：

```java
            Set<SubscribeTopic> targets = topicRegistry.getSubscribesByTopic(
                    will.getWillTopic(), willQoS);
            if (targets.isEmpty()) {
                log.debug("no subscribers for will topic [{}], skip fan-out", will.getWillTopic());
                return;
            }
            List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                    targets, session.getClientId(), willQoS, will.isRetain());
            for (SubscriptionDelivery.Delivery delivery : deliveries) {
```

改为（完整替换 `publishWill` 方法，保留既有属性、过期、保留消息与指标逻辑）：

```java
    private void publishWill(MqttSession session) {
        MqttSession.Will will = session.getWill();
        if (will == null || will.getWillTopic() == null) {
            return;
        }
        MqttQoS willQoS = will.getMqttQoS() == null ? MqttQoS.AT_MOST_ONCE : will.getMqttQoS();
        long publishedAt = System.currentTimeMillis();
        PublishProperties willProperties = PublishProperties.fromWill(will, publishedAt);
        boolean expired = willProperties.expired(publishedAt);
        byte[] payload = will.getWillMessage() == null ? new byte[0] : will.getWillMessage();
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, willQoS, will.isRetain(),
                0, will.getWillTopic(), Unpooled.wrappedBuffer(payload),
                willProperties.toDeliveryProperties(publishedAt, null));
        try {
            if (messageRegistry != null && will.isRetain() && !expired) {
                messageRegistry.saveRetainMessage(RetainMessage.of(source, willProperties));
            }
            if (expired) {
                MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                return;
            }
            Set<SubscribeTopic> targets = topicRegistry.getSubscribesByTopic(
                    will.getWillTopic(), willQoS);
            if (targets.isEmpty()) {
                log.debug("no normal subscribers for will topic [{}], skip normal fan-out",
                        will.getWillTopic());
            } else {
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
                    MqttPublishMessage message = MessageUtils.wrapPublishMessage(source,
                            delivery.qos(), packetId, subscriber.getProtocolVersion(),
                            delivery.retain(), delivery.extraProperties(),
                            willProperties.expiryAtMillis(), publishedAt);
                    subscriber.write(message, delivery.qos().value() > 0);
                }
            }
            sharedDispatcher.dispatch(source, session, willProperties,
                    willProperties.expiryAtMillis(), false);
        } finally {
            MessageUtils.safeRelease(source);
            if (!expired) {
                MetricsManagerHolder.get().recordWillPublished();
            }
        }
    }
```

- [x] **Step 4: 在 `CommonProcessor` PUBREL 路径增加共享扇出**

在 PUBREL 分支的普通 `for (SubscriptionDelivery.Delivery delivery : deliveries)` 循环之后、`Optional.ofNullable(context.getTimeAckManager()...)` 之前增加：

```java
                        context.getSharedSubscriptionDispatcher().dispatch(
                                pmsg, session, publishProperties, expiryAtMillis, false);
```

- [x] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest test`

Expected: BUILD SUCCESS。

> QoS2 共享投递的端到端行为由 Task 12 的 QoS2 网络测试覆盖；`CommonProcessor` 的修改只是同一 dispatcher 调用，无需单独构造完整上下文。

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java
git commit -m "feat(v5): 接入 QoS2 与 Will 共享投递"
```

---

## Task 11: CONNACK 能力宣告与 README

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ServerCapabilities.java`
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ServerCapabilitiesTest.java`
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java`
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttProtocolCompatibilityTest.java`
- Modify: `jmqx-broker/README.md`

- [x] **Step 1: 更新测试断言为 1**

`ServerCapabilitiesTest`：

```java
        assertTrue(capabilities.sharedSubscriptionAvailable());
```

```java
        assertEquals(1, intProperty(properties, SHARED_SUBSCRIPTION_AVAILABLE));
```

`MqttMessageBuilderTest`：

```java
        assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE.value())).value());
```

`MqttProtocolCompatibilityTest`：

```java
        assertEquals(1, ((MqttProperties.IntegerProperty) shared).value());
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest='ServerCapabilitiesTest,MqttMessageBuilderTest,MqttProtocolCompatibilityTest' test`

Expected: 断言失败（当前宣告 0）。

- [x] **Step 3: 修改 `ServerCapabilities`**

`DEFAULTS`：

```java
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
```

`from(MqttConfiguration)`：

```java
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
```

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest='ServerCapabilitiesTest,MqttMessageBuilderTest,MqttProtocolCompatibilityTest' test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 更新 README**

将 `CONNACK Shared Subscription Available` 行改为：

```markdown
| CONNACK `Shared Subscription Available`                      | ✅   | 固定宣告为 `1`；共享订阅支持组内轮询与集群 best-effort 选路                                                                                                                          | 多消费者负载均衡消费同一主题                            |
```

将 `Shared Subscription（$share/...）` 行改为：

```markdown
| Shared Subscription（`$share/...`）                          | ✅   | `$share/{shareName}/{filter}` 解析与校验；组内在线成员轮询；集群按组选择节点并通过定向 `PUBLISH_SHARED` 投递；离线成员不排队、不投递 retained；非法 filter 返回 SUBACK `0x8F`，v5 No Local=1 断开 `0x82`；支持 SID/RAP/QoS0/1/2 与 v3 客户端                                                                 | 多消费者负载均衡消费同一主题                            |
```

在 README 底部说明中追加：

```markdown
> 共享订阅为在线语义：离线成员不参与选路、不进入离线队列；订阅共享不投递 retained。集群共享投递是 best-effort，目标节点无成员或节点退出时该组消息丢弃，不回退广播。
```

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ServerCapabilities.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ServerCapabilitiesTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttProtocolCompatibilityTest.java \
        jmqx-broker/README.md
git commit -m "feat(v5): 宣告共享订阅能力"
```

---

## Task 12: 网络闭环测试

**Files:**
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SharedSubscriptionTest.java`

- [x] **Step 1: 扩展 `RawMqttClient`**

增加方法：

```java
    /**
     * 发送 SUBSCRIBE 但不等待 SUBACK。
     *
     * @param topic      主题过滤器
     * @param option     订阅选项
     * @param properties 订阅属性
     * @return 报文标识
     */
    public int sendSubscribe(String topic, MqttSubscriptionOption option, MqttProperties properties) {
        int messageId = nextPacketId();
        MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
                .messageId(messageId)
                .addSubscription(topic, option)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
        writeAndFlush(subscribe);
        return messageId;
    }

    /**
     * 订阅并返回原始 SUBACK，不把拒绝码当作异常。
     *
     * @param topic      主题过滤器
     * @param option     订阅选项
     * @param properties 订阅属性
     * @return SUBACK
     */
    public MqttSubAckMessage subscribeAndAwaitRaw(String topic, MqttSubscriptionOption option,
                                                  MqttProperties properties) {
        int messageId = sendSubscribe(topic, option, properties);
        MqttSubAckMessage ack = (MqttSubAckMessage) awaitMessage(
                msg -> msg instanceof MqttSubAckMessage
                        && ((MqttSubAckMessage) msg).variableHeader().messageId() == messageId,
                Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("SUBACK timeout: " + topic);
        }
        return ack;
    }
```

- [x] **Step 2: 写网络测试类**

```java
package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MQTT 5 共享订阅网络闭环测试。
 *
 * @author maxid
 * @since 2026/12/6
 */
@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(120)
class Mqtt5SharedSubscriptionTest {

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
        config.getClusterConfig().setNamespace("jmqx-shared-" + UUID.randomUUID());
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

    private static MqttProperties sid(int value) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(SUBSCRIPTION_IDENTIFIER.value(), value));
        return properties;
    }

    @Test
    void connackAdvertisesSharedSubscriptionAvailable() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "shared-connack", true, 0, null);
            MqttProperties properties = ack.variableHeader().properties();
            assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                    SHARED_SUBSCRIPTION_AVAILABLE.value())).value());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void roundRobinsWithinGroup() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort());
             RawMqttClient second = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "shared-a", true, 0, null);
            second.connect(MqttVersion.MQTT_5, "shared-b", true, 0, null);
            first.subscribeAndAwait("$share/g/round/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            second.subscribeAndAwait("$share/g/round/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "shared-pub", true, 0, null);

            for (int i = 0; i < 4; i++) {
                publisher.publish("round/topic", "m" + i, MqttQoS.AT_MOST_ONCE);
            }

            Set<String> firstPayloads = awaitPayloads(first, 2);
            Set<String> secondPayloads = awaitPayloads(second, 2);

            assertEquals(Set.of("m0", "m1", "m2", "m3"),
                    union(firstPayloads, secondPayloads));
            assertTrue(disjoint(firstPayloads, secondPayloads));
            assertNoPublish(first);
            assertNoPublish(second);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void normalAndSharedSubscribersBothReceive() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient normal = new RawMqttClient(config.getPort());
             RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            normal.connect(MqttVersion.MQTT_5, "normal-sub", true, 0, null);
            shared.connect(MqttVersion.MQTT_5, "shared-sub", true, 0, null);
            normal.subscribeAndAwait("both/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            shared.subscribeAndAwait("$share/g/both/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "both-pub", true, 0, null);
            publisher.publish("both/topic", "both", MqttQoS.AT_MOST_ONCE);

            assertEquals(Set.of("both"), awaitPayloads(normal, 1));
            assertEquals(Set.of("both"), awaitPayloads(shared, 1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void offlineSharedMemberIsSkippedAndNotQueued() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        String offlineClientId = "shared-offline";
        try (RawMqttClient first = new RawMqttClient(config.getPort());
             RawMqttClient second = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "shared-online", true, 0, null);
            second.connect(MqttVersion.MQTT_5, offlineClientId, true, 30, null);
            first.subscribeAndAwait("$share/g/off/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            second.subscribeAndAwait("$share/g/off/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
        }
        awaitStatus(config, offlineClientId, SessionStatus.OFFLINE);

        try (RawMqttClient online = new RawMqttClient(config.getPort());
             RawMqttClient resumed = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            online.connect(MqttVersion.MQTT_5, "shared-online-2", true, 30, null);
            online.subscribeAndAwait("$share/g/off/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "off-pub", true, 0, null);
            for (int i = 0; i < 3; i++) {
                publisher.publish("off/topic", "o" + i, MqttQoS.AT_MOST_ONCE);
            }
            assertEquals(3, awaitPayloads(online, 3).size());

            MqttConnAckMessage ack = resumed.connect(MqttVersion.MQTT_5, offlineClientId,
                    false, 30, null);
            assertTrue(ack.variableHeader().isSessionPresent());
            assertNoPublish(resumed);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void sharedSubscribeDoesNotDeliverRetained() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient publisher = new RawMqttClient(config.getPort());
             RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient normal = new RawMqttClient(config.getPort())) {
            publisher.connect(MqttVersion.MQTT_5, "ret-pub", true, 0, null);
            int retainedMessageId = publisher.publish("shared/retained",
                    "retained".getBytes(StandardCharsets.UTF_8), MqttQoS.AT_LEAST_ONCE,
                    MqttProperties.NO_PROPERTIES, true);
            publisher.awaitPubAck(retainedMessageId);

            shared.connect(MqttVersion.MQTT_5, "ret-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/shared/retained", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            assertNoPublish(shared);

            normal.connect(MqttVersion.MQTT_5, "ret-normal", true, 0, null);
            normal.subscribeAndAwait("shared/retained", option(MqttQoS.AT_LEAST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            assertEquals(Set.of("retained"), awaitPayloads(normal, 1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void subscriptionIdentifierIsDelivered() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_5, "sid-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/sid/topic", option(MqttQoS.AT_LEAST_ONCE), sid(77));
            publisher.connect(MqttVersion.MQTT_5, "sid-pub", true, 0, null);
            publisher.publishAndAwaitAck("sid/topic", "sid", MqttQoS.AT_LEAST_ONCE);

            MqttPublishMessage message = shared.awaitPublishPayload("sid", TIMEOUT);
            assertNotNull(message);
            try {
                List<MqttProperties.MqttProperty<?>> identifiers = message.variableHeader()
                        .properties().getProperties(SUBSCRIPTION_IDENTIFIER.value());
                assertEquals(1, identifiers.size());
                assertEquals(77, ((MqttProperties.IntegerProperty) identifiers.get(0)).value());
            } finally {
                ReferenceCountUtil.release(message);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void invalidSharedFilterReturnsTopicFilterInvalid() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "invalid-shared", true, 0, null);
            MqttSubAckMessage ack = client.subscribeAndAwaitRaw("$share/g/",
                    option(MqttQoS.AT_MOST_ONCE), MqttProperties.NO_PROPERTIES);
            assertEquals(0x8F, ack.payload().grantedQoSLevels().get(0) & 0xFF);
            // 连接仍可用
            client.ping();
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void noLocalSharedSubscriptionDisconnectsWithProtocolError() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "no-local-shared", true, 0, null);
            client.sendSubscribe("$share/g/nl/topic",
                    new MqttSubscriptionOption(MqttQoS.AT_LEAST_ONCE, true, false,
                            MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE),
                    MqttProperties.NO_PROPERTIES);

            MqttMessage disconnect = client.awaitMessage(
                    msg -> msg.fixedHeader().messageType() == MqttMessageType.DISCONNECT,
                    TIMEOUT);
            assertNotNull(disconnect, "expected DISCONNECT");
            assertEquals(0x82, ((MqttReasonCodeAndPropertiesVariableHeader)
                    disconnect.variableHeader()).reasonCode() & 0xFF);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void qos2SharedDeliveryCompletesHandshake() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_5, "q2-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/q2/topic", option(MqttQoS.EXACTLY_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "q2-pub", true, 0, null);
            publisher.publishQos2AndAwaitComplete("q2/topic", "q2");

            MqttPublishMessage message = shared.awaitPublishPayload("q2", TIMEOUT);
            assertNotNull(message);
            int packetId = message.variableHeader().packetId();
            assertEquals(MqttQoS.EXACTLY_ONCE, message.fixedHeader().qosLevel());
            ReferenceCountUtil.release(message);

            shared.write(new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.PUBREC, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(packetId)));
            MqttMessage pubRel = shared.awaitMessage(
                    msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBREL
                            && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == packetId,
                    TIMEOUT);
            assertNotNull(pubRel, "expected PUBREL");
            shared.write(new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.PUBCOMP, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                    MqttMessageIdVariableHeader.from(packetId)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void unsubscribeStopsSharedDelivery() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_5, "unsub-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/unsub/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "unsub-pub", true, 0, null);
            publisher.publish("unsub/topic", "before", MqttQoS.AT_MOST_ONCE);
            assertEquals(Set.of("before"), awaitPayloads(shared, 1));

            shared.unsubscribeAndAwait(99, "$share/g/unsub/topic");
            publisher.publish("unsub/topic", "after", MqttQoS.AT_MOST_ONCE);
            assertNoPublish(shared);
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void twoGroupsEachReceiveOneCopy() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort());
             RawMqttClient second = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "group1", true, 0, null);
            second.connect(MqttVersion.MQTT_5, "group2", true, 0, null);
            first.subscribeAndAwait("$share/g1/two/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            second.subscribeAndAwait("$share/g2/two/topic", option(MqttQoS.AT_MOST_ONCE),
                    MqttProperties.NO_PROPERTIES);
            publisher.connect(MqttVersion.MQTT_5, "two-pub", true, 0, null);
            publisher.publish("two/topic", "two", MqttQoS.AT_MOST_ONCE);

            assertEquals(Set.of("two"), awaitPayloads(first, 1));
            assertEquals(Set.of("two"), awaitPayloads(second, 1));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void v3ClientCanUseSharedSubscription() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient shared = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            shared.connect(MqttVersion.MQTT_3_1_1, "v3-shared", true, 0, null);
            shared.subscribeAndAwait("$share/g/v3/topic", MqttQoS.AT_MOST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "v3-pub", true, 0, null);
            publisher.publish("v3/topic", "v3", MqttQoS.AT_MOST_ONCE);

            assertEquals(Set.of("v3"), awaitPayloads(shared, 1));
        } finally {
            broker.shutdown();
        }
    }

    private static Set<String> awaitPayloads(RawMqttClient client, int count) {
        Set<String> payloads = new HashSet<>();
        for (int i = 0; i < count; i++) {
            MqttPublishMessage message = client.awaitPublish(TIMEOUT);
            assertNotNull(message, "missing publish #" + i);
            try {
                payloads.add(new String(payloadBytes(message), StandardCharsets.UTF_8));
            } finally {
                ReferenceCountUtil.release(message);
            }
        }
        return payloads;
    }

    private static void assertNoPublish(RawMqttClient client) {
        MqttPublishMessage message = client.awaitPublish(Duration.ofMillis(500));
        if (message != null) {
            ReferenceCountUtil.release(message);
        }
        assertNull(message, "unexpected shared publish");
    }

    private static byte[] payloadBytes(MqttPublishMessage message) {
        byte[] bytes = new byte[message.payload().readableBytes()];
        message.payload().getBytes(message.payload().readerIndex(), bytes);
        return bytes;
    }

    private static Set<String> union(Set<String> first, Set<String> second) {
        Set<String> all = new HashSet<>(first);
        all.addAll(second);
        return all;
    }

    private static boolean disjoint(Set<String> first, Set<String> second) {
        for (String value : first) {
            if (second.contains(value)) {
                return false;
            }
        }
        return true;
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
                throw new AssertionError("interrupted while waiting for " + clientId, e);
            }
        }
        throw new AssertionError("session " + clientId + " not " + status);
    }
}
```

- [x] **Step 3: 运行网络测试**

Run: `mvn -pl jmqx-broker -Djmqx.network.tests=true -Dtest=Mqtt5SharedSubscriptionTest test`

Expected: BUILD SUCCESS，全部用例通过。若 `offlineSharedMemberIsSkippedAndNotQueued` 因会话过期清理时序失败，先把该测试的 `sessionExpirySweepIntervalMillis` 调大或等待 `OFFLINE` 状态后再发布，不要放宽断言。

- [x] **Step 4: 提交**

```bash
git add jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SharedSubscriptionTest.java
git commit -m "test(v5): 增加共享订阅网络闭环测试"
```

---

## Task 13: 集群共享投递集成测试

**Files:**
- Modify: `jmqx-cluster/src/test/java/plus/jmqx/broker/BootstrapTest.java`

- [x] **Step 1: 增加集群共享订阅测试**

在 `BootstrapTest` 增加：

```java
    @Test
    void testSharedSubscriptionClusterRoundRobin() throws Exception {
        LoggerContext loggerContext = (LoggerContext) LoggerFactory.getILoggerFactory();
        loggerContext.getLogger("root").setLevel(Level.INFO);
        loggerContext.getLogger("plus.jmqx.broker").setLevel(Level.INFO);

        String namespace = "jmqx-shared-cluster-" + UUID.randomUUID().toString().split("-")[0];
        String topic = "cluster/shared";
        String node1 = "node-1";
        String node2 = "node-2";
        String clusterUrls = "127.0.0.1:7771,127.0.0.1:7772";
        ExecutorService exec = Executors.newFixedThreadPool(2);
        exec.submit(() -> cluster(namespace, node1, clusterUrls, 7771, 10,
                true, 1883, 8883, 1884, 8884));
        exec.submit(() -> cluster(namespace, node2, clusterUrls, 7772, 10,
                true, 2883, 9883, 2884, 9884));
        Thread.sleep(3000);
        try {
            ReceiveContext<?> context1 = NamespaceContextHolder.get(namespace, node1).getContext();
            MqttDevice first = connect("shared-cluster-a", 1883);
            first.subscribe("$share/g/" + topic, MqttQoS.AT_MOST_ONCE);
            MqttDevice second = connect("shared-cluster-b", 2883);
            second.subscribe("$share/g/" + topic, MqttQoS.AT_MOST_ONCE);

            long deadline = System.currentTimeMillis() + 5000;
            while (System.currentTimeMillis() < deadline
                    && context1.getClusterRegistry().resolveSharedRoutes(topic).isEmpty()) {
                Thread.sleep(50);
            }
            assertFalse(context1.getClusterRegistry().resolveSharedRoutes(topic).isEmpty(),
                    "shared route not propagated");

            MqttDevice publisher = connect("shared-cluster-pub", 1883);
            for (int i = 0; i < 10; i++) {
                publisher.connection.channel().writeAndFlush(MqttMessageBuilder.publishMessage(
                        false, MqttQoS.AT_MOST_ONCE, 0, topic,
                        Unpooled.wrappedBuffer(("m" + i).getBytes(StandardCharsets.UTF_8))));
            }

            int firstCount = countPublishes(first, 8000);
            int secondCount = countPublishes(second, 8000);
            assertEquals(10, firstCount + secondCount);
            assertTrue(firstCount >= 1 && secondCount >= 1);
            assertTrue(Math.abs(firstCount - secondCount) <= 1);
        } finally {
            exec.shutdownNow();
        }
    }

    private static int countPublishes(MqttDevice device, long timeoutMillis) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        int count = 0;
        while (System.currentTimeMillis() < deadline) {
            MqttMessage message = awaitPublish(device.inbox,
                    msg -> msg instanceof MqttPublishMessage, 1);
            if (message == null) {
                break;
            }
            ((MqttPublishMessage) message).release();
            count++;
        }
        return count;
    }
```

补充 import：

```java
import static org.junit.jupiter.api.Assertions.assertFalse;
```

- [x] **Step 2: 运行集群测试**

Run: `mvn -pl jmqx-cluster -Djmqx.integration.tests=true -Dtest=BootstrapTest#testSharedSubscriptionClusterRoundRobin test`

Expected: BUILD SUCCESS，两个节点各收到约一半消息。若固定端口被占用，先确认没有残留 Broker 进程；不要改端口绕过测试。

- [x] **Step 3: 提交**

```bash
git add jmqx-cluster/src/test/java/plus/jmqx/broker/BootstrapTest.java
git commit -m "test(v5): 增加集群共享订阅集成测试"
```

---

## Task 14: 回归、基准与文档同步

**Files:**
- Modify: `jmqx-broker/README.md`（若 Task 11 未覆盖完整）
- Modify: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`
- Modify: `docs/superpowers/specs/2026-12-06-jmqx-mqtt5-phase-e-shared-subscriptions-design.md`
- Modify: 本计划文件（勾选全部 Task）

- [x] **Step 1: 运行 broker 全量测试**

```bash
mvn -pl jmqx-broker test
mvn -pl jmqx-broker -Djmqx.network.tests=true test
mvn -pl jmqx-broker -Djmqx.integration.tests=true test
```

Expected: 全部通过。若 `MassiveConnectionTest` 在 macOS 因 `kern.ipc.somaxconn=128` 偶发失败，记录并在同一环境重跑确认，不修改测试阈值。

- [x] **Step 2: 运行 client 与 cluster 回归**

```bash
mvn -pl jmqx-client -am -Djmqx.integration.tests=true test
mvn -pl jmqx-client -Dtest='*IT' test
mvn -pl jmqx-cluster test
mvn -pl jmqx-cluster -Djmqx.integration.tests=true test
```

Expected: 全部通过。

- [x] **Step 3: 运行无共享订阅基准**

```bash
mvn -pl jmqx-broker -Djmqx.benchmark.tests=true -Dtest=MqttLoadBenchmarkTest test
```

连续运行 3 次，记录中位数吞吐；与 Phase D 基线（`284aaea`，7101 msg/s）比较，要求 ≥ 90%。

Expected: 三次中位数 ≥ 6391 msg/s；若低于门槛，先检查共享匹配快路径是否产生额外分配，再优化后重跑。

- [x] **Step 4: 更新路线图**

在 `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`：

- Phase E 行状态改为已实现，补充“组内轮询、集群 best-effort、CONNACK 宣告 1”；
- §5.7 CONNACK 中 `Shared Subscription Available = 0（保持）` 改为 `= 1`；
- 验收章节补充 Phase E 的回归与网络/集群测试结论。

- [x] **Step 5: 更新设计文档状态**

将 `docs/superpowers/specs/2026-12-06-jmqx-mqtt5-phase-e-shared-subscriptions-design.md` 的状态改为：

```markdown
- **状态**: 已实现并通过验收（日期以实际回归完成日为准）
```

并在文末追加“实现结果”小节，记录实际提交、测试数量与基准结果；不要修改原有设计决策。

- [x] **Step 6: 勾选本计划**

将本文件所有 `- [ ]` 改为 `- [x]`，并在末尾追加“实际提交”列表。

- [x] **Step 7: 提交文档**

```bash
git add jmqx-broker/README.md \
        docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md \
        docs/superpowers/specs/2026-12-06-jmqx-mqtt5-phase-e-shared-subscriptions-design.md \
        docs/superpowers/plans/2026-12-06-jmqx-mqtt5-phase-e-shared-subscriptions.md
git commit -m "docs(v5): Phase E 共享订阅验收完成"
```

---

## 完成标准

1. `SharedTopicFilter`、`TopicMatcher`、`DefaultSharedSubscriptionRegistry`、`SharedSubscriptionDispatcher` 单元测试全部通过。
2. `mvn -pl jmqx-broker test`、network、integration 全部通过。
3. `mvn -pl jmqx-client -am ...`、`mvn -pl jmqx-cluster test` 全部通过。
4. 集群共享订阅测试两节点均分且无重复。
5. 无共享订阅基准 ≥ 90% 基线。
6. README、路线图、设计文档与计划文件同步完成，所有 Task 勾选。



---

## 实际提交

Phase E 实现提交 `1eb0610` 至 `5d24359`（含两端；分支 `dev`，未推送），按 Task 分组：

| Task | 提交 |
| --- | --- |
| Task 1 共享订阅解析与主题匹配 | `1eb0610` feat(v5): 增加共享订阅解析与主题匹配；`d21a693` fix(v5): 共享订阅主题匹配改为迭代并补充边界测试 |
| Task 2 共享订阅注册表 | `2c01ea4` feat(v5): 增加共享订阅注册表；`e81bc69` test(v5): 补充共享订阅注册表精确匹配与缓存失效用例；`0c7e6ea` fix(v5): 加固共享订阅注册表并发与缓存一致性 |
| Task 3 集群消息模型 | `a2027af` feat(v5): 增加共享订阅集群消息模型；`5e228d3` fix(v5): 校验共享组消息字段并补集群模型测试 |
| Task 4 集群共享路由与 `PUBLISH_SHARED` 接收 | `5cfc16f` feat(v5): 增加集群共享订阅路由；`84035de` fix(v5): 加固集群共享路由并发与缓存一致性；`357a8a4` fix(v5): 修正共享路由墓碑语义与回归测试 |
| Task 5 投递计划与共享订阅分发器 | `3baa3e1` feat(v5): 增加共享订阅分发器；`1fdc7f5` fix(v5): 优化共享分发器快路径与失败指标；`350c98a` fix(v5): 修正共享分发器轮询游标重置 |
| Task 6 上下文注入与会话销毁清理 | `a85e161` feat(v5): 注入共享订阅注册表并清理会话成员；`ae3714a` test(v5): 覆盖共享订阅集群退订决策 |
| Task 7 SUBSCRIBE 解析、ACL 与注册 | `3e1ce89` feat(v5): 接入共享订阅 SUBSCRIBE 流程；`40b1d42` fix(v5): 收紧共享订阅回滚与 v3 拒绝码 |
| Task 8 UNSUBSCRIBE 共享退订 | `11fab1c` feat(v5): 接入共享订阅 UNSUBSCRIBE 流程；`b8ecfcc` fix(v5): 修正共享退订集群决策并补流程测试 |
| Task 9 PUBLISH 本地共享扇出与目标节点投递 | `4f4c420` feat(v5): 接入共享订阅 PUBLISH 扇出；`3fe5b36` fix(v5): 收紧共享订阅 PUBLISH 扇出 |
| Task 10 QoS2 PUBREL 扇出与 Will 共享投递 | `2ead9e3` feat(v5): 接入 QoS2 与 Will 共享投递；`7d52361` fix(v5): 加固 Will 共享投递 |
| Task 11 CONNACK 能力宣告与 README | `d6d6b30` feat(v5): 宣告共享订阅能力；`779a279` fix(v5): 修正共享订阅能力文档与断言 |
| Task 12 网络闭环测试 | `52d3566` test(v5): 增加共享订阅网络闭环测试；`4dea60c` fix(v5): 加固共享订阅网络测试 |
| Task 13 集群共享投递集成测试 | `4417d6a` test(v5): 增加集群共享订阅集成测试；`115255d` fix(v5): 加固集群共享订阅测试时序 |
| 最终加固 | `5d24359` fix(v5): 对齐共享订阅边界语义与文档 |
| 设计与计划 | `e0dc718` 共享订阅设计文档；`6c2b872` Phase E 实现计划 |
