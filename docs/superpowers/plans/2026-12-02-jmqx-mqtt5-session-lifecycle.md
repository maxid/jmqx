# jmqx MQTT v5 首期会话生命周期 Implementation Plan

> **状态（2026-12-03）**：Phase A 已实现并通过全量回归与最终审查（broker 112/0、网络 25/0、client IT 35/0、Bootstrap IT 4/0；jmqx-cluster 无集成 IT）。
> 实现提交范围 `0a37c90..26455f6`（dev，未推送）；全部 14 个 Task 步骤已勾选完成。
> 非阻塞遗留见 Task 13 开头清单；其中 1–6、8、9、11、12 已在 `2026-12-03-jmqx-mqtt5-phase-a-hardening.md` 关闭（`8571ec5..6e962cd`），遗留 10 仅做顺序改善。

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 `jmqx-broker` 落地 MQTT v5 会话生命周期：Clean Start、Session Expiry、`sessionPresent`、Will Delay/Properties、Assigned Client Identifier，并把网络连接与会话状态解耦。

**Architecture:** 新增每 TCP 连接一个 `MqttConnection`、每 clientId 一个持久 `MqttSession`、每命名空间一个 `SessionManager` 与 `ExpiryQueue`。CONNECT/DISCONNECT/网络断开的生命周期转换统一由 `SessionManager` 在 clientId 分段锁内完成；订阅 `SubscribeTopic` 继续指向 `MqttSession`，重连不重建订阅。

**Tech Stack:** JDK 17、Netty 4.1.119 `netty-codec-mqtt`、reactor-netty、Project Reactor、Lombok、JUnit 5。

**Spec:** `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`

---

## Scope Check

本计划只覆盖 spec 的 **Phase A（会话生命周期）**。B/C/D/E/F 是独立阶段，各自需要单独计划；本计划不修改 Topic Alias、Receive Maximum、订阅选项、共享订阅、增强认证。

---

## File Structure

| 文件 | 职责 |
|------|------|
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java` | 新增会话过期/分配 ID 配置 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/SessionStatus.java` | 新增 `DESTROYED` |
| `jmqx-broker/src/main/java/plus/jmqx/broker/metrics/MetricsManager.java` | 新增 default 会话指标方法 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MqttPropertiesUtils.java` | v5 Property 读取工具（新增） |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java` | 持久会话状态、连接委托、Will 扩展 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java` | 每 TCP 连接状态与写路径（新增） |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ExpiryQueue.java` | 分桶过期/Will 调度（新增） |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/SessionManager.java` | 生命周期 SPI（新增） |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java` | 生命周期实现（新增） |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/SessionEventSink.java` | 会话关闭事件回调（新增） |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ClientIdResolver.java` | 空 clientId 规则与分配（新增） |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ReceiveContext.java` | 暴露 SessionManager、shutdown |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/AbstractReceiveContext.java` | 创建 SessionManager、实现 shutdown |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java` | 入站按连接当前会话分发 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/transport/receiver/impl/Mqtt*Receiver.java` | 创建 `MqttConnection` |
| `jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java` | 集群取代走 `SessionManager.destroy` |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java` | CONNECT 流程改为 SessionManager |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java` | DISCONNECT 属性/原因码 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java` | CONNACK `sessionPresent`/属性重载 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageUtils.java` | 按目标协议版本构造 PUBLISH（v3 不带 Properties） |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/RetainMessage.java` | Retain 按目标版本构造 PUBLISH |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SessionMessage.java` | 离线消息按目标版本构造 PUBLISH |
| `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java` | fan-out 传目标协议版本 |
| `jmqx-broker/src/main/java/plus/jmqx/broker/Bootstrap.java` | shutdown 关闭 SessionManager |
| `jmqx-example/jmqx-spring-boot/src/main/java/plus/jmqx/example/broker/config/MqttBrokerConfigurationFactory.java` | 配置映射 |
| `jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java` | raw Netty 测试客户端（新增） |
| `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SessionLifecycleTest.java` | 网络集成测试（新增） |
| `jmqx-broker/README.md` / `README.md` | v5 表、配置、changelog |

---

## Task 1: 配置、状态与指标基础

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/SessionStatus.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/metrics/MetricsManager.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttSessionConfigTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.SessionStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class MqttSessionConfigTest {

    @Test
    void sessionLifecycleDefaults() {
        MqttConfiguration config = new MqttConfiguration();
        assertEquals(1000L, config.getSessionExpirySweepIntervalMillis());
        assertEquals(10000, config.getMaxExpiryTasksPerTick());
        assertEquals(0L, config.getMaxSessionExpiryInterval());
        assertEquals(0L, config.getV3SessionExpirySeconds());
        assertEquals("jmqx-", config.getAssignedClientIdPrefix());
    }

    @Test
    void destroyedStatusExists() {
        assertNotNull(SessionStatus.valueOf("DESTROYED"));
    }
}
```

- [x] **Step 2: 运行测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttSessionConfigTest test`
Expected: 编译失败，提示 `getSessionExpirySweepIntervalMillis` / `DESTROYED` 不存在。

- [x] **Step 3: 实现配置与状态**

在 `MqttConfiguration` 的“海量设备支撑配置”区块末尾追加：

```java
    /**
     * 会话过期/Will Delay 扫描周期（毫秒）
     */
    private Long sessionExpirySweepIntervalMillis = 1000L;

    /**
     * 单次扫描最多处理的任务数，防止大规模同时过期造成长停顿
     */
    private Integer maxExpiryTasksPerTick = 10000;

    /**
     * v5 会话过期上限（秒），0=不限制；超过时 CONNACK 回写实际值
     */
    private Long maxSessionExpiryInterval = 0L;

    /**
     * v3 持久会话过期（秒），0=永不过期
     */
    private Long v3SessionExpirySeconds = 0L;

    /**
     * 服务端分配 clientId 前缀
     */
    private String assignedClientIdPrefix = "jmqx-";
```

在 `SessionStatus` 的 `OFFLINE` 后追加：

```java
    /**
     * 已销毁
     */
    DESTROYED
```

在 `MetricsManager` 末尾追加：

```java
    /**
     * 会话创建 +1
     */
    default void recordSessionCreated() {
    }

    /**
     * 会话恢复 +1
     */
    default void recordSessionResumed() {
    }

    /**
     * 会话过期 +1
     */
    default void recordSessionExpired() {
    }

    /**
     * Will 消息发布 +1
     */
    default void recordWillPublished() {
    }

    /**
     * 服务端分配 clientId +1
     */
    default void recordAssignedClientId() {
    }
```

- [x] **Step 4: 运行测试，确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttSessionConfigTest test`
Expected: `BUILD SUCCESS`，2 个测试通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/SessionStatus.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/metrics/MetricsManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttSessionConfigTest.java
git commit -m "feat(v5): 增加会话生命周期配置、DESTROYED 状态与指标 SPI"
```

---

## Task 2: MQTT 5 属性工具与 Will 模型

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MqttPropertiesUtils.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MqttPropertiesUtilsTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.util;

import io.netty.handler.codec.mqtt.MqttProperties;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class MqttPropertiesUtilsTest {

    @Test
    void readsIntegerStringBinaryAndUserProperties() {
        MqttProperties props = new MqttProperties();
        props.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL.value(), 30));
        props.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "text/plain"));
        props.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.CORRELATION_DATA.value(), "cid".getBytes(StandardCharsets.UTF_8)));
        props.add(new MqttProperties.UserProperty("tenant", "t1"));
        props.add(new MqttProperties.UserProperty("trace", "tr-1"));

        assertEquals(30, MqttPropertiesUtils.getInt(
                props, MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL));
        assertEquals("text/plain", MqttPropertiesUtils.getString(
                props, MqttProperties.MqttPropertyType.CONTENT_TYPE));
        assertArrayEquals("cid".getBytes(StandardCharsets.UTF_8), MqttPropertiesUtils.getBinary(
                props, MqttProperties.MqttPropertyType.CORRELATION_DATA));
        Map<String, String> user = MqttPropertiesUtils.getUserProperties(props);
        assertEquals("t1", user.get("tenant"));
        assertEquals("tr-1", user.get("trace"));
        assertNull(MqttPropertiesUtils.getString(
                props, MqttProperties.MqttPropertyType.RESPONSE_TOPIC));
    }

    @Test
    void unsignedSessionExpirySupportsMaxValue() {
        MqttProperties props = new MqttProperties();
        props.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), -1));
        assertEquals(4294967295L, MqttPropertiesUtils.getUnsignedInt(
                props, MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL));
    }
}
```

- [x] **Step 2: 运行测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttPropertiesUtilsTest test`
Expected: 编译失败，`MqttPropertiesUtils` 不存在。

- [x] **Step 3: 实现 MqttPropertiesUtils**

```java
package plus.jmqx.broker.mqtt.util;

import io.netty.handler.codec.mqtt.MqttProperties;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * MQTT 5 Property 读取工具
 *
 * @author maxid
 * @since 2026/12/2
 */
public final class MqttPropertiesUtils {

    private MqttPropertiesUtils() {
    }

    /**
     * 读取整型属性（byte/int 属性在 Netty 中均为 IntegerProperty）
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 值；不存在返回 null
     */
    public static Integer getInt(MqttProperties props, MqttProperties.MqttPropertyType type) {
        if (props == null) {
            return null;
        }
        MqttProperties.MqttProperty<?> property = props.getProperty(type.value());
        if (property instanceof MqttProperties.IntegerProperty integerProperty) {
            return integerProperty.value();
        }
        return null;
    }

    /**
     * 读取整型属性，缺省返回默认值
     *
     * @param props 属性集合
     * @param type  属性类型
     * @param def   默认值
     * @return 值
     */
    public static int getInt(MqttProperties props, MqttProperties.MqttPropertyType type, int def) {
        Integer value = getInt(props, type);
        return value == null ? def : value;
    }

    /**
     * 读取无符号 32 位整数属性（Session Expiry 等）
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 无符号值；不存在返回 null
     */
    public static Long getUnsignedInt(MqttProperties props, MqttProperties.MqttPropertyType type) {
        Integer value = getInt(props, type);
        return value == null ? null : Integer.toUnsignedLong(value);
    }

    /**
     * 读取字符串属性
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 值；不存在返回 null
     */
    public static String getString(MqttProperties props, MqttProperties.MqttPropertyType type) {
        if (props == null) {
            return null;
        }
        MqttProperties.MqttProperty<?> property = props.getProperty(type.value());
        if (property instanceof MqttProperties.StringProperty stringProperty) {
            return stringProperty.value();
        }
        return null;
    }

    /**
     * 读取二进制属性
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 值；不存在返回 null
     */
    public static byte[] getBinary(MqttProperties props, MqttProperties.MqttPropertyType type) {
        if (props == null) {
            return null;
        }
        MqttProperties.MqttProperty<?> property = props.getProperty(type.value());
        if (property instanceof MqttProperties.BinaryProperty binaryProperty) {
            return binaryProperty.value();
        }
        return null;
    }

    /**
     * 读取单字节属性（Payload Format Indicator 等）
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 值；不存在返回 null
     */
    public static Byte getByte(MqttProperties props, MqttProperties.MqttPropertyType type) {
        Integer value = getInt(props, type);
        return value == null ? null : value.byteValue();
    }

    /**
     * 读取全部 User Property
     *
     * @param props 属性集合
     * @return 有序用户属性 Map
     */
    public static Map<String, String> getUserProperties(MqttProperties props) {
        if (props == null) {
            return Collections.emptyMap();
        }
        List<? extends MqttProperties.MqttProperty<?>> properties =
                props.getProperties(MqttProperties.MqttPropertyType.USER_PROPERTY.value());
        if (properties == null || properties.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> result = new LinkedHashMap<>();
        for (MqttProperties.MqttProperty<?> property : properties) {
            if (property instanceof MqttProperties.UserProperty userProperty) {
                result.put(userProperty.value().key, userProperty.value().value);
            }
        }
        return result;
    }
}
```

- [x] **Step 4: 扩展 `MqttSession.Will`**

把 `MqttSession` 内现有的 `Will` 替换为：

```java
    /**
     * 遗愿消息
     */
    @Data
    @Builder
    public static class Will {

        /**
         * 是否保留
         */
        private boolean isRetain;

        /**
         * 遗愿主题
         */
        private String willTopic;

        /**
         * 遗愿消息体
         */
        private byte[] willMessage;

        /**
         * 遗愿 QoS
         */
        private MqttQoS mqttQoS;

        /**
         * Will Delay Interval（秒）
         */
        private long delaySeconds;

        /**
         * Message Expiry Interval（秒）
         */
        private int messageExpiryInterval;

        /**
         * Payload Format Indicator
         */
        private Byte payloadFormat;

        /**
         * Content Type
         */
        private String contentType;

        /**
         * Response Topic
         */
        private String responseTopic;

        /**
         * Correlation Data
         */
        private byte[] correlationData;

        /**
         * User Properties
         */
        private Map<String, String> userProperties;

    }
```

在 `MqttSession` import 区补：

```java
import java.util.Map;
```

- [x] **Step 5: 运行测试，确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttPropertiesUtilsTest test`
Expected: `BUILD SUCCESS`。

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MqttPropertiesUtils.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MqttPropertiesUtilsTest.java
git commit -m "feat(v5): 增加 MQTT 5 属性读取工具与 Will Properties 模型"
```

---

## Task 3: CONNACK `sessionPresent` 与附加属性

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttMessageBuilderTest {

    @Test
    void v5ConnAckCarriesSessionPresentAndAssignedId() {
        MqttProperties extra = new MqttProperties();
        extra.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value(), "jmqx-abc"));

        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                MqttVersion.MQTT_5.protocolLevel(), true, extra);

        assertTrue(ack.variableHeader().isSessionPresent());
        MqttProperties properties = ack.variableHeader().properties();
        assertEquals("jmqx-abc", ((MqttProperties.StringProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value())).value());
        assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.RETAIN_AVAILABLE.value())).value());
        assertEquals(0, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE.value())).value());
    }

    @Test
    void v3ConnAckCarriesSessionPresentWithoutProperties() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                MqttVersion.MQTT_3_1_1.protocolLevel(), true, null);
        assertTrue(ack.variableHeader().isSessionPresent());
        assertSame(MqttProperties.NO_PROPERTIES, ack.variableHeader().properties());
    }

    @Test
    void rejectedConnAckDoesNotClaimSession() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED,
                MqttVersion.MQTT_5.protocolLevel(), false, null);
        assertFalse(ack.variableHeader().isSessionPresent());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                ack.variableHeader().connectReturnCode());
    }
}
```

> 说明：拒绝连接必须由调用方传 `sessionPresent=false`；该约束由 `ConnectProcessor.rejected` 保证。

- [x] **Step 2: 运行测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttMessageBuilderTest test`
Expected: 编译失败，`connectAckMessage(..., boolean, MqttProperties)` 不存在。

- [x] **Step 3: 实现重载**

把 `MqttMessageBuilder.connectAckMessage(MqttConnectReturnCode, byte)` 替换为：

```java
    /**
     * 创建 CONNACK 消息
     *
     * @param connectReturnCode 连接返回码
     * @param version           MQTT 协议版本
     * @return CONNACK 消息
     */
    public static MqttConnAckMessage connectAckMessage(MqttConnectReturnCode connectReturnCode, byte version) {
        return connectAckMessage(connectReturnCode, version, false, null);
    }

    /**
     * 创建 CONNACK 消息（带 sessionPresent 与附加属性）
     *
     * @param connectReturnCode 连接返回码
     * @param version           MQTT 协议版本
     * @param sessionPresent    是否复用了已有会话
     * @param extraProperties   附加属性（v5）；v3 忽略
     * @return CONNACK 消息
     */
    public static MqttConnAckMessage connectAckMessage(MqttConnectReturnCode connectReturnCode, byte version,
                                                       boolean sessionPresent,
                                                       MqttProperties extraProperties) {
        MqttProperties properties = MqttProperties.NO_PROPERTIES;
        if (MqttVersion.MQTT_5.protocolLevel() == version) {
            properties = new MqttProperties();
            // support retain msg
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.RETAIN_AVAILABLE.value(), 1));
            // don't support shared subscription
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE.value(), 0));
            if (extraProperties != null) {
                for (MqttProperties.MqttProperty<?> property : extraProperties.listAll()) {
                    properties.add(property);
                }
            }
            // mqtt3.0 error code transform
            switch (connectReturnCode) {
                case CONNECTION_REFUSED_IDENTIFIER_REJECTED:
                    connectReturnCode = CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID;
                    break;
                case CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION:
                    connectReturnCode = CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION;
                    break;
                case CONNECTION_REFUSED_SERVER_UNAVAILABLE:
                    connectReturnCode = CONNECTION_REFUSED_SERVER_UNAVAILABLE_5;
                    break;
                case CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD:
                    connectReturnCode = CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD;
                    break;
                case CONNECTION_REFUSED_NOT_AUTHORIZED:
                    connectReturnCode = CONNECTION_REFUSED_NOT_AUTHORIZED_5;
                    break;
                default:
                    break;
            }
        }
        MqttConnAckVariableHeader mqttConnAckVariableHeader =
                new MqttConnAckVariableHeader(connectReturnCode, sessionPresent, properties);
        MqttFixedHeader mqttFixedHeader = new MqttFixedHeader(
                MqttMessageType.CONNACK, false, MqttQoS.AT_MOST_ONCE, false, 0X02);
        return new MqttConnAckMessage(mqttFixedHeader, mqttConnAckVariableHeader);
    }
```

- [x] **Step 4: 运行测试，确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttMessageBuilderTest,MqttProtocolCompatibilityTest test`
Expected: 全部通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java
git commit -m "feat(v5): CONNACK 支持 sessionPresent 与 Assigned Client Identifier"
```

---

## Task 4: 分桶过期队列 ExpiryQueue

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ExpiryQueue.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ExpiryQueueTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.session;

import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ExpiryQueueTest {

    private ExpiryQueue queue(int maxPerTick) {
        return new ExpiryQueue(1000L, maxPerTick, Schedulers.newSingle("test-expiry"), false);
    }

    @Test
    void schedulesAndCancelsByKeyAndType() {
        ExpiryQueue queue = queue(100);
        AtomicInteger runs = new AtomicInteger();
        queue.schedule("c1", ExpiryQueue.TaskType.WILL, 2000L, runs::incrementAndGet);
        queue.cancel("c1", ExpiryQueue.TaskType.WILL);
        queue.sweepOnce(3000L);
        assertEquals(0, runs.get());
        queue.dispose();
    }

    @Test
    void sameKeyAndTypeReplacesOldTask() {
        ExpiryQueue queue = queue(100);
        AtomicInteger runs = new AtomicInteger();
        queue.schedule("c1", ExpiryQueue.TaskType.SESSION_EXPIRY, 1000L, () -> runs.addAndGet(1));
        queue.schedule("c1", ExpiryQueue.TaskType.SESSION_EXPIRY, 2000L, () -> runs.addAndGet(10));
        queue.sweepOnce(1500L);
        assertEquals(0, runs.get());
        queue.sweepOnce(2500L);
        assertEquals(10, runs.get());
        queue.dispose();
    }

    @Test
    void limitsTasksPerTickAndLeavesRemainder() {
        ExpiryQueue queue = queue(2);
        AtomicInteger runs = new AtomicInteger();
        for (int i = 0; i < 5; i++) {
            queue.schedule("c" + i, ExpiryQueue.TaskType.SESSION_EXPIRY, 1000L, runs::incrementAndGet);
        }
        queue.sweepOnce(1500L);
        assertEquals(2, runs.get());
        queue.sweepOnce(1500L);
        assertEquals(4, runs.get());
        queue.sweepOnce(1500L);
        assertEquals(5, runs.get());
        queue.dispose();
    }
}
```

- [x] **Step 2: 运行测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ExpiryQueueTest test`
Expected: 编译失败，`ExpiryQueue` 不存在。

- [x] **Step 3: 实现 ExpiryQueue**

```java
package plus.jmqx.broker.mqtt.session;

import lombok.extern.slf4j.Slf4j;
import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 会话过期 / Will Delay 分桶调度队列
 * <p>
 * 按秒分桶，单线程周期扫描；每 tick 限批，避免大规模同时过期造成长停顿。
 *
 * @author maxid
 * @since 2026/12/2
 */
@Slf4j
public final class ExpiryQueue implements Disposable {

    /**
     * 任务类型
     */
    public enum TaskType {
        /**
         * 会话过期
         */
        SESSION_EXPIRY,
        /**
         * Will 延迟发布
         */
        WILL
    }

    private final long                                       tickMillis;
    private final int                                        maxTasksPerTick;
    private final Scheduler                                  scheduler;
    private final ConcurrentHashMap<Long, ConcurrentHashMap<String, ExpiryTask>> buckets =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ExpiryTask>                          tasks   =
            new ConcurrentHashMap<>();
    private final Disposable                                 ticker;

    /**
     * 创建并启动过期队列
     *
     * @param tickMillis     扫描周期
     * @param maxTasksPerTick 单 tick 最大任务数
     */
    public ExpiryQueue(long tickMillis, int maxTasksPerTick) {
        this(tickMillis, maxTasksPerTick, null, true);
    }

    /**
     * 创建过期队列（测试可关闭自动启动）
     *
     * @param tickMillis      扫描周期
     * @param maxTasksPerTick 单 tick 最大任务数
     * @param scheduler       调度器；null 时创建专用单线程
     * @param autoStart       是否启动周期扫描
     */
    ExpiryQueue(long tickMillis, int maxTasksPerTick, Scheduler scheduler, boolean autoStart) {
        this.tickMillis = Math.max(1L, tickMillis);
        this.maxTasksPerTick = Math.max(1, maxTasksPerTick);
        this.scheduler = scheduler != null ? scheduler : Schedulers.newSingle("jmqx-session-expiry");
        this.ticker = autoStart ? this.scheduler.schedulePeriodically(
                () -> {
                    try {
                        sweepOnce(System.currentTimeMillis());
                    } catch (Exception e) {
                        log.error("session expiry sweep error", e);
                    }
                },
                this.tickMillis, this.tickMillis, TimeUnit.MILLISECONDS) : null;
    }

    /**
     * 调度任务；同 key + type 的旧任务会被取消
     *
     * @param key      会话标识
     * @param type     任务类型
     * @param deadline 截止时间（epoch millis）
     * @param action   任务动作
     */
    public void schedule(String key, TaskType type, long deadline, Runnable action) {
        String taskKey = taskKey(key, type);
        long bucketKey = bucketOf(deadline);
        ExpiryTask task = new ExpiryTask(taskKey, bucketKey, action, new AtomicBoolean(false));
        ExpiryTask old = tasks.put(taskKey, task);
        if (old != null) {
            old.cancelled.set(true);
            removeFromBucket(old);
        }
        buckets.computeIfAbsent(bucketKey, k -> new ConcurrentHashMap<>()).put(taskKey, task);
    }

    /**
     * 取消任务
     *
     * @param key  会话标识
     * @param type 任务类型
     */
    public void cancel(String key, TaskType type) {
        ExpiryTask task = tasks.remove(taskKey(key, type));
        if (task != null) {
            task.cancelled.set(true);
            removeFromBucket(task);
        }
    }

    /**
     * 执行一次扫描（测试可见）
     *
     * @param now 当前时间（epoch millis）
     */
    void sweepOnce(long now) {
        long currentBucket = bucketOf(now);
        int processed = 0;
        for (Long bucketKey : buckets.keySet()) {
            if (bucketKey > currentBucket) {
                continue;
            }
            ConcurrentHashMap<String, ExpiryTask> bucket = buckets.get(bucketKey);
            if (bucket == null) {
                continue;
            }
            Iterator<Map.Entry<String, ExpiryTask>> iterator = bucket.entrySet().iterator();
            while (iterator.hasNext() && processed < maxTasksPerTick) {
                Map.Entry<String, ExpiryTask> entry = iterator.next();
                iterator.remove();
                processed++;
                ExpiryTask task = entry.getValue();
                tasks.remove(entry.getKey(), task);
                if (task.cancelled.get()) {
                    continue;
                }
                try {
                    task.action.run();
                } catch (Exception e) {
                    log.warn("session expiry task error key={}", entry.getKey(), e);
                }
            }
            if (bucket.isEmpty()) {
                buckets.remove(bucketKey, bucket);
            }
            if (processed >= maxTasksPerTick) {
                break;
            }
        }
    }

    /**
     * 关闭队列
     */
    @Override
    public void dispose() {
        if (ticker != null && !ticker.isDisposed()) {
            ticker.dispose();
        }
        buckets.clear();
        tasks.clear();
    }

    /**
     * 是否已关闭
     *
     * @return 是否已关闭
     */
    @Override
    public boolean isDisposed() {
        return ticker != null && ticker.isDisposed();
    }

    private void removeFromBucket(ExpiryTask task) {
        ConcurrentHashMap<String, ExpiryTask> bucket = buckets.get(task.bucketKey());
        if (bucket == null) {
            return;
        }
        bucket.remove(task.key(), task);
        if (bucket.isEmpty()) {
            buckets.remove(task.bucketKey(), bucket);
        }
    }

    private String taskKey(String key, TaskType type) {
        return type.name() + ':' + key;
    }

    private long bucketOf(long deadline) {
        return deadline / tickMillis * tickMillis;
    }

    /**
     * 过期任务
     */
    private record ExpiryTask(String key, long bucketKey, Runnable action, AtomicBoolean cancelled) {
    }
}
```

- [x] **Step 4: 运行测试，确认通过**

Run: `mvn -pl jmqx-broker -Dtest=ExpiryQueueTest test`
Expected: `BUILD SUCCESS`，3 个测试通过。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ExpiryQueue.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ExpiryQueueTest.java
git commit -m "feat(v5): 增加会话过期与 Will Delay 分桶调度队列"
```

---

## Task 5: MqttConnection 与 MqttSession 解耦

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Rewrite: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionStateTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.channel;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttConnectionStateTest {

    @Test
    void attachAndSupersedeGuard() {
        MqttConnection connection = new MqttConnection(null, null);
        MqttSession placeholder = MqttSession.placeholder(connection, null);
        connection.attach(placeholder);

        assertSame(placeholder, connection.currentSession());
        assertTrue(connection.isCurrent(placeholder));

        connection.markSuperseded();
        assertFalse(connection.isCurrent(placeholder));
    }

    @Test
    void reconnectGenerationIncreases() {
        MqttConnection first = new MqttConnection(null, null);
        MqttSession session = MqttSession.placeholder(first, null);
        first.attach(session);
        long generation = session.getGeneration();

        MqttConnection second = new MqttConnection(null, null);
        second.attach(session);
        assertTrue(session.getGeneration() > generation);
        assertSame(second, session.getMqttConnection());
    }
}
```

- [x] **Step 2: 运行测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttConnectionStateTest test`
Expected: 编译失败，`MqttConnection` / `MqttSession.placeholder` 不存在。

- [x] **Step 3: 新增 MqttConnection**

```java
package plus.jmqx.broker.mqtt.channel;

import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.mqtt.retry.Ack;
import plus.jmqx.broker.mqtt.retry.RetryAck;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;

import java.lang.reflect.Constructor;
import java.time.Duration;
import java.util.function.Consumer;

/**
 * MQTT 网络连接（每 TCP 连接一个）
 *
 * @author maxid
 * @since 2026/12/2
 */
@Slf4j
@Getter
public class MqttConnection {

    private final Connection       connection;
    private final TimeAckManager   timeAckManager;
    private final String           address;

    private volatile MqttSession   session;
    private volatile boolean       superseded;
    private volatile Disposable    closeDisposable;

    /**
     * 创建网络连接（允许 null，便于单元测试）
     *
     * @param connection      Netty 连接
     * @param timeAckManager  重试管理器
     */
    public MqttConnection(Connection connection, TimeAckManager timeAckManager) {
        this.connection = connection;
        this.timeAckManager = timeAckManager;
        this.address = connection != null && connection.address() != null
                ? connection.address().toString().replaceAll("/", "")
                : "";
    }

    /**
     * 初始化连接与占位会话
     *
     * @param connection     Netty 连接
     * @param timeAckManager 重试管理器
     * @return 网络连接
     */
    public static MqttConnection init(Connection connection, TimeAckManager timeAckManager) {
        MqttConnection mqttConnection = new MqttConnection(connection, timeAckManager);
        mqttConnection.session = MqttSession.placeholder(mqttConnection, timeAckManager);
        return mqttConnection;
    }

    /**
     * 当前会话
     *
     * @return 会话
     */
    public MqttSession currentSession() {
        return session;
    }

    /**
     * 绑定持久会话
     *
     * @param session 会话
     */
    public void attach(MqttSession session) {
        this.session = session;
        session.attach(this);
    }

    /**
     * 标记为被接管，忽略后续 onDispose
     */
    public void markSuperseded() {
        this.superseded = true;
    }

    /**
     * 是否为当前有效连接
     *
     * @param session 会话
     * @return 是否有效
     */
    public boolean isCurrent(MqttSession session) {
        return !superseded && this.session == session;
    }

    /**
     * 写入消息
     *
     * @param mqttMessage 消息
     * @param retry       是否注册重试
     */
    public void write(MqttMessage mqttMessage, boolean retry) {
        MqttSession current = this.session;
        if (current == null) {
            MessageUtils.safeRelease(mqttMessage);
            return;
        }
        if (Boolean.TRUE.equals(current.getIsCluster()) && !current.active()) {
            MessageUtils.safeRelease(mqttMessage);
            return;
        }
        if (retry) {
            MqttMessage reply = getReplyMqttMessage(mqttMessage);
            Runnable runnable = () -> writeMono(Mono.just(reply));
            Runnable cleaner = () -> MessageUtils.safeRelease(reply);
            Ack ack = new RetryAck(current.generateId(reply.fixedHeader().messageType(), getMessageId(reply)),
                    5, 5, runnable, timeAckManager, cleaner);
            ack.start();
            writeMono(Mono.just(mqttMessage));
        } else {
            writeMono(Mono.just(mqttMessage));
        }
    }

    /**
     * 立即写出消息（用于 DISCONNECT 0x8E 等控制报文）
     *
     * @param mqttMessage 消息
     */
    public void writeAndFlush(MqttMessage mqttMessage) {
        if (connection != null && connection.channel().isActive()) {
            connection.channel().writeAndFlush(mqttMessage);
        }
    }

    /**
     * 写出并刷新后关闭连接；写失败也会关闭
     *
     * @param mqttMessage 消息
     */
    public void writeAndClose(MqttMessage mqttMessage) {
        if (connection != null && connection.channel().isActive()) {
            connection.channel().writeAndFlush(mqttMessage).addListener(future -> close());
        } else {
            close();
        }
    }

    /**
     * 注册 10 秒延迟关闭
     */
    public void registryDelayTcpClose() {
        if (connection == null) {
            return;
        }
        this.closeDisposable = Mono.fromRunnable(() -> {
            if (!connection.isDisposed()) {
                connection.dispose();
            }
        }).delaySubscription(Duration.ofSeconds(10)).subscribe();
    }

    /**
     * 注册关闭回调；连接被接管后不再回调
     *
     * @param consumer 回调
     */
    public void onDispose(Consumer<MqttConnection> consumer) {
        if (connection == null) {
            return;
        }
        connection.onDispose(() -> {
            if (!superseded && session != null && session.getMqttConnection() == this) {
                consumer.accept(this);
            }
        });
    }

    /**
     * 关闭连接
     */
    public void close() {
        if (closeDisposable != null && !closeDisposable.isDisposed()) {
            closeDisposable.dispose();
        }
        if (connection != null && !connection.isDisposed()) {
            connection.dispose();
        }
    }

    /**
     * 连接是否活跃
     *
     * @return 是否活跃
     */
    public boolean active() {
        return connection != null && !connection.isDisposed();
    }

    private void writeMono(Mono<MqttMessage> messageMono) {
        if (connection == null) {
            return;
        }
        if (connection.channel().isActive() && connection.channel().isWritable()) {
            connection.outbound().sendObject(messageMono).then().subscribe();
        }
    }

    private int getMessageId(MqttMessage mqttMessage) {
        Object object = mqttMessage.variableHeader();
        if (object instanceof MqttPublishVariableHeader publishVariableHeader) {
            return publishVariableHeader.packetId();
        } else if (object instanceof MqttMessageIdVariableHeader messageIdVariableHeader) {
            return messageIdVariableHeader.messageId();
        } else {
            return -1;
        }
    }

    private MqttMessage getReplyMqttMessage(MqttMessage mqttMessage) {
        if (mqttMessage instanceof MqttPublishMessage publishMessage) {
            return publishMessage.copy().retain(Integer.MAX_VALUE >> 2);
        } else {
            return mqttMessage;
        }
    }

    /**
     * 设置重发标记并构建副本
     *
     * @param mqttMessage 原消息
     * @return 带重发标记的消息
     */
    @SuppressWarnings("unused")
    private MqttMessage getDupMessage(MqttMessage mqttMessage) {
        MqttFixedHeader oldFixedHeader = mqttMessage.fixedHeader();
        MqttFixedHeader fixedHeader = new MqttFixedHeader(oldFixedHeader.messageType(), true,
                oldFixedHeader.qosLevel(), oldFixedHeader.isRetain(), oldFixedHeader.remainingLength());
        Object payload = mqttMessage.payload();
        try {
            Constructor<?> constructor = mqttMessage.getClass().getDeclaredConstructors()[0];
            constructor.setAccessible(true);
            if (constructor.getParameterCount() == 2) {
                return (MqttMessage) constructor.newInstance(fixedHeader, mqttMessage.variableHeader());
            } else {
                return (MqttMessage) constructor.newInstance(fixedHeader, mqttMessage.variableHeader(), payload);
            }
        } catch (Exception e) {
            return mqttMessage;
        }
    }
}
```

- [x] **Step 4: 重写 MqttSession**

用下面的内容整体替换 `MqttSession.java`（保留原有包名与 import；如编译提示缺少 import，按提示补齐）：

```java
package plus.jmqx.broker.mqtt.channel;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import lombok.Builder;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.ConnectRequest;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.core.Disposable;
import reactor.netty.Connection;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * MQTT 持久会话（每 clientId 一个）
 *
 * @author maxid
 * @since 2025/4/9 17:50
 */
@Slf4j
@Getter
@Setter
public class MqttSession {

    private volatile MqttConnection mqttConnection;

    private volatile Connection     connection;

    private volatile String         clientId;

    private volatile SessionStatus  status;

    private volatile long           authTime;

    private volatile long           connectTime;

    private volatile boolean        sessionPersistent;

    private volatile Will           will;

    private volatile long           keepalive;

    private volatile String         username;

    private volatile String         address;

    private volatile byte           protocolVersion;

    private volatile long           sessionExpiryInterval;

    private volatile long           expireAt;

    private volatile String         assignedClientId;

    private volatile long           connectSessionExpiry;

    private volatile long           generation;

    @JsonIgnore
    private volatile Set<SubscribeTopic> topics;

    @JsonIgnore
    private volatile Boolean        isCluster = false;

    @JsonIgnore
    private transient volatile AtomicInteger atomicInteger;

    @JsonIgnore
    private transient volatile Map<Integer, MqttPublishMessage> qos2MsgCache;

    /**
     * QoS2 飞行消息上限（0=不限制）
     */
    @JsonIgnore
    private volatile int maxInflightQos2 = 0;

    @JsonIgnore
    private volatile Map<MqttMessageType, Map<Integer, Disposable>> replyMqttMessageMap;

    @JsonIgnore
    private volatile TimeAckManager timeAckManager;

    /**
     * 初始化 MQTT 连接会话（兼容旧入口）
     *
     * @param connection     连接
     * @param timeAckManager 确认管理器
     * @return MQTT 连接会话
     */
    public static MqttSession init(Connection connection, TimeAckManager timeAckManager) {
        return MqttConnection.init(connection, timeAckManager).currentSession();
    }

    /**
     * 创建占位会话
     *
     * @param mqttConnection 网络连接
     * @param timeAckManager 确认管理器
     * @return 占位会话
     */
    static MqttSession placeholder(MqttConnection mqttConnection, TimeAckManager timeAckManager) {
        MqttSession session = new MqttSession();
        session.setTopics(ConcurrentHashMap.newKeySet());
        session.setAtomicInteger(new AtomicInteger(0));
        session.setReplyMqttMessageMap(new ConcurrentHashMap<>());
        session.setQos2MsgCache(new ConcurrentHashMap<>());
        session.setTimeAckManager(timeAckManager);
        session.setStatus(SessionStatus.INIT);
        session.setMqttConnection(mqttConnection);
        session.setConnection(mqttConnection != null ? mqttConnection.getConnection() : null);
        session.setAddress(mqttConnection != null ? mqttConnection.getAddress() : null);
        return session;
    }

    /**
     * 绑定网络连接并递增 generation
     *
     * @param mqttConnection 网络连接
     */
    public void attach(MqttConnection mqttConnection) {
        this.mqttConnection = mqttConnection;
        this.connection = mqttConnection != null ? mqttConnection.getConnection() : null;
        this.address = mqttConnection != null ? mqttConnection.getAddress() : null;
        this.generation++;
    }

    /**
     * 新会话初始化
     *
     * @param request CONNECT 请求
     */
    public void initFromConnect(ConnectRequest request) {
        this.clientId = request.clientId();
        this.username = request.username();
        this.protocolVersion = request.protocolVersion();
        this.keepalive = request.keepalive();
        this.will = request.will();
        this.connectSessionExpiry = request.sessionExpiryInterval();
        this.sessionPersistent = request.sessionExpiryInterval() > 0;
        this.authTime = System.currentTimeMillis();
        this.connectTime = System.currentTimeMillis();
        this.status = SessionStatus.ONLINE;
    }

    /**
     * 恢复会话时更新连接相关字段
     *
     * @param request CONNECT 请求
     */
    public void updateFromConnect(ConnectRequest request) {
        this.username = request.username();
        this.protocolVersion = request.protocolVersion();
        this.keepalive = request.keepalive();
        this.will = request.will();
        this.connectSessionExpiry = request.sessionExpiryInterval();
        this.sessionPersistent = request.sessionExpiryInterval() > 0;
        this.authTime = System.currentTimeMillis();
        this.connectTime = System.currentTimeMillis();
    }

    /**
     * 取消或处置底层任务或资源
     */
    public void disposableClose() {
        MqttConnection current = this.mqttConnection;
        if (current != null) {
            Disposable close = current.getCloseDisposable();
            if (close != null && !close.isDisposed()) {
                close.dispose();
            }
        }
    }

    /**
     * 连接是否活跃
     *
     * @return 是否活跃
     */
    public boolean isActive() {
        return status == SessionStatus.ONLINE && mqttConnection != null && mqttConnection.active();
    }

    /**
     * 设置 QoS2 飞行消息上限
     *
     * @param maxInflightQos2 上限，0=不限制
     */
    public void setMaxInflightQos2(int maxInflightQos2) {
        this.maxInflightQos2 = maxInflightQos2;
    }

    /**
     * 缓存 QoS 2 消息
     *
     * @param messageId      消息 ID
     * @param publishMessage 发布消息
     * @return true 缓存成功，false 缓存已满拒绝
     */
    public boolean cacheQos2Msg(int messageId, MqttPublishMessage publishMessage) {
        if (maxInflightQos2 > 0 && qos2MsgCache.size() >= maxInflightQos2) {
            log.warn("QoS2 inflight limit reached for [{}], max={}, dropping msgId={}",
                    clientId, maxInflightQos2, messageId);
            MessageUtils.safeRelease(publishMessage);
            return false;
        }
        qos2MsgCache.put(messageId, publishMessage);
        return true;
    }

    /**
     * 缓存中是否存在 QoS 2 消息
     *
     * @param messageId 消息 ID
     * @return 是否存在 QoS 2 消息
     */
    public Boolean existQos2Msg(int messageId) {
        return qos2MsgCache.containsKey(messageId);
    }

    /**
     * 从缓存中移除 QoS 2 消息
     *
     * @param messageId 消息 ID
     * @return 发布消息
     */
    public MqttPublishMessage removeQos2Msg(int messageId) {
        return qos2MsgCache.remove(messageId);
    }

    /**
     * 关闭设备连接
     */
    public void close() {
        MqttConnection current = this.mqttConnection;
        this.clearConnectionState();
        if (!this.sessionPersistent && this.topics != null) {
            this.topics.clear();
        }
        if (current != null) {
            current.close();
        }
    }

    /**
     * 注册关闭设备连接延时事件
     *
     * @return 当前会话
     */
    public MqttSession registryDelayTcpClose() {
        MqttConnection current = this.mqttConnection;
        if (current != null) {
            current.registryDelayTcpClose();
        }
        return this;
    }

    /**
     * 注册关闭连接时要执行的任务
     *
     * @param consumer 关闭回调
     */
    public void registryClose(Consumer<MqttSession> consumer) {
        MqttConnection current = this.mqttConnection;
        if (current != null) {
            current.onDispose(connection -> consumer.accept(this));
        }
    }

    /**
     * 会话是否活跃
     *
     * @return 是否活跃
     */
    public boolean active() {
        return status == SessionStatus.ONLINE;
    }

    /**
     * MQTT 消息 ID 上限（1-65535）
     */
    private static final int MAX_PACKET_ID = 65535;

    /**
     * 生成序列消息 ID（无锁 CAS 版本）
     *
     * @return 消息 ID（1-65535）；全占满时返回 -1
     */
    public int generateMessageId() {
        for (; ; ) {
            int value = atomicInteger.incrementAndGet();
            if (value > MAX_PACKET_ID) {
                atomicInteger.compareAndSet(value, 0);
                continue;
            }
            if (!qos2MsgCache.containsKey(value)) {
                return value;
            }
            if (qos2MsgCache.size() >= MAX_PACKET_ID) {
                log.warn("all packet IDs in use for [{}] ({}), skip publish", clientId, MAX_PACKET_ID);
                return -1;
            }
            Thread.yield();
        }
    }

    /**
     * 生成消息 ID
     *
     * @param type      消息类型
     * @param messageId 消息ID
     * @return 消息 ID
     */
    public long generateId(MqttMessageType type, Integer messageId) {
        return (long) connection.channel().hashCode() << 32 | (long) type.value() << 28 | messageId << 4 >>> 4;
    }

    /**
     * 写入消息
     *
     * @param mqttMessage 消息体
     * @param retry       是否重试
     */
    public void write(MqttMessage mqttMessage, boolean retry) {
        MqttConnection current = this.mqttConnection;
        if (current == null) {
            MessageUtils.safeRelease(mqttMessage);
            return;
        }
        current.write(mqttMessage, retry);
    }

    /**
     * 取消重发
     *
     * @param type      消息类型
     * @param messageId 消息 ID
     */
    public void cancelRetry(MqttMessageType type, Integer messageId) {
        this.removeReply(type, messageId);
    }

    /**
     * 清理连接相关状态
     */
    public void clearConnectionState() {
        if (this.replyMqttMessageMap != null) {
            this.clearReplyMessage();
        }
        if (this.qos2MsgCache != null) {
            this.qos2MsgCache.values().forEach(MessageUtils::safeRelease);
            this.qos2MsgCache.clear();
        }
        MqttConnection current = this.mqttConnection;
        if (current != null) {
            Disposable close = current.getCloseDisposable();
            if (close != null && !close.isDisposed()) {
                close.dispose();
            }
        }
        this.mqttConnection = null;
        this.connection = null;
    }

    private void removeReply(MqttMessageType type, Integer messageId) {
        Optional.ofNullable(replyMqttMessageMap.get(type))
                .map(messageIds -> messageIds.remove(messageId))
                .ifPresent(Disposable::dispose);
    }

    private void clearReplyMessage() {
        replyMqttMessageMap.values().forEach(maps -> maps.values().forEach(Disposable::dispose));
        replyMqttMessageMap.clear();
    }

    /**
     * 遗愿消息
     */
    @Data
    @Builder
    public static class Will {

        private boolean isRetain;

        private String willTopic;

        private byte[] willMessage;

        private MqttQoS mqttQoS;

        private long delaySeconds;

        private int messageExpiryInterval;

        private Byte payloadFormat;

        private String contentType;

        private String responseTopic;

        private byte[] correlationData;

        private Map<String, String> userProperties;

    }

    /**
     * 输出会话信息
     *
     * @return 会话字符串
     */
    @Override
    public String toString() {
        return "MqttSession{" + "address='" + address + '\'' + ", clientId='" + clientId + '\''
                + ", status=" + status + ", keepalive=" + keepalive + ", username='" + username + "'}";
    }

}
```

> 注意：`generateId` 使用 `connection.channel()`；若 `connection` 为 null（纯状态单测），不要调用该方法。真实连接路径一定有值。

- [x] **Step 5: 运行测试，确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttConnectionStateTest test`
Expected: `BUILD SUCCESS`。

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionStateTest.java
git commit -m "refactor(v5): 拆分 MqttConnection 与持久 MqttSession"
```

---

## Task 6: 跨版本 PUBLISH 属性隔离

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageUtils.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/RetainMessage.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SessionMessage.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`
- Test: add to `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttProtocolCompatibilityTest.java`

- [x] **Step 1: 写失败测试**

在 `MqttProtocolCompatibilityTest` 追加：

```java
    @Test
    void wrapPublishStripsPropertiesForV3Target() {
        io.netty.buffer.ByteBuf payload = io.netty.buffer.Unpooled.wrappedBuffer("x".getBytes());
        io.netty.handler.codec.mqtt.MqttProperties properties = new io.netty.handler.codec.mqtt.MqttProperties();
        properties.add(new io.netty.handler.codec.mqtt.MqttProperties.StringProperty(
                io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "text/plain"));
        io.netty.handler.codec.mqtt.MqttPublishMessage source = outerPublish(properties, payload);

        io.netty.handler.codec.mqtt.MqttPublishMessage v3 =
                plus.jmqx.broker.mqtt.util.MessageUtils.wrapPublishMessage(
                        source, io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, 0,
                        MqttVersion.MQTT_3_1_1.protocolLevel());
        io.netty.handler.codec.mqtt.MqttPublishMessage v5 =
                plus.jmqx.broker.mqtt.util.MessageUtils.wrapPublishMessage(
                        source, io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, 0,
                        MqttVersion.MQTT_5.protocolLevel());

        assertSame(io.netty.handler.codec.mqtt.MqttProperties.NO_PROPERTIES, v3.variableHeader().properties());
        org.junit.jupiter.api.Assertions.assertNotNull(
                v5.variableHeader().properties().getProperty(
                        io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE.value()));
        io.netty.buffer.ReferenceCountUtil.release(source);
    }

    private static io.netty.handler.codec.mqtt.MqttPublishMessage outerPublish(
            io.netty.handler.codec.mqtt.MqttProperties properties, io.netty.buffer.ByteBuf payload) {
        io.netty.handler.codec.mqtt.MqttFixedHeader fixed = new io.netty.handler.codec.mqtt.MqttFixedHeader(
                io.netty.handler.codec.mqtt.MqttMessageType.PUBLISH, false,
                io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, false, 0);
        io.netty.handler.codec.mqtt.MqttPublishVariableHeader header =
                new io.netty.handler.codec.mqtt.MqttPublishVariableHeader("t", 0, properties);
        return new io.netty.handler.codec.mqtt.MqttPublishMessage(fixed, header, payload);
    }
```

> 说明：Netty 的 `MqttEncoder` 本身会按 channel 协议版本丢弃 v3 的 Properties，因此本任务不是修线上报文损坏，而是让业务层显式按目标版本构造消息：避免 v5 元数据在内部流转/离线队列/未来自定义编码器中被错误传播，也让「v3 目标无 Properties」成为可测试的契约。

- [x] **Step 2: 运行测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttProtocolCompatibilityTest test`
Expected: 编译失败，3 参数 `wrapPublishMessage` 不存在。

- [x] **Step 3: 增加按版本包装**

在 `MessageUtils` 增加：

```java
    /**
     * 按目标协议版本包装发布消息；v3 目标剥离 MQTT 5 Properties
     *
     * @param message        源发布消息
     * @param mqttQoS        下发 QoS
     * @param messageId      消息 ID
     * @param protocolVersion 目标协议版本
     * @return 发布消息
     */
    public static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                        int messageId, byte protocolVersion) {
        MqttPublishVariableHeader srcVariableHeader = message.variableHeader();
        MqttFixedHeader srcFixedHeader = message.fixedHeader();
        MqttFixedHeader fixedHeader = new MqttFixedHeader(srcFixedHeader.messageType(), false,
                mqttQoS, false, srcFixedHeader.remainingLength());
        MqttProperties properties = MqttVersion.MQTT_5.protocolLevel() == protocolVersion
                ? srcVariableHeader.properties() : MqttProperties.NO_PROPERTIES;
        MqttPublishVariableHeader variableHeader =
                new MqttPublishVariableHeader(srcVariableHeader.topicName(), messageId, properties);
        return new MqttPublishMessage(fixedHeader, variableHeader, message.payload().copy());
    }
```

在 `MessageUtils` import 区补：

```java
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
```

- [x] **Step 4: 更新 fan-out 调用点**

`PublishProcessor.send(Set<SubscribeTopic>, ...)` 内：

```java
MqttPublishMessage pmsg = MessageUtils.wrapPublishMessage(
        message, t2.getQoS(), packetId, t2.getSession().getProtocolVersion());
```

`PublishProcessor.send(String clientId, ...)` 内：

```java
MqttPublishMessage pmsg = MessageUtils.wrapPublishMessage(
        message, matched.getQoS(), packetId, session.getProtocolVersion());
```

`CommonProcessor` PUBREL 扇出内：

```java
t2.getSession().write(MessageUtils.wrapPublishMessage(
        pmsg, t2.getQoS(), packetId, t2.getSession().getProtocolVersion()), t2.getQoS().value() > 0);
```

`RetainMessage.toPublishMessage` 改为：

```java
    public MqttPublishMessage toPublishMessage(MqttSession session, int topicQos) {
        int packetId = qos > 0 ? session.generateMessageId() : 0;
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], degrade retain msg to QoS0", session.getClientId());
            packetId = 0;
        }
        MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(topicQos, this.qos));
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body),
                    JacksonUtil.json2Map(userProperties, String.class, String.class));
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, retain, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }
```

`SessionMessage.toPublishMessage` 改为：

```java
    public MqttPublishMessage toPublishMessage(MqttSession session) {
        int packetId = qos > 0 ? session.generateMessageId() : 0;
        if (packetId < 0) {
            log.warn("no available packet ID for [{}], degrade offline msg to QoS0", session.getClientId());
            packetId = 0;
        }
        MqttQoS deliveryQos = MqttQoS.valueOf(this.qos);
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            return MqttMessageBuilder.publishMessage(false, deliveryQos, packetId, topic,
                    PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body),
                    JacksonUtil.json2Map(userProperties, String.class, String.class));
        }
        return MqttMessageBuilder.publishMessage(false, deliveryQos, packetId, topic,
                PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(body));
    }
```

在 `RetainMessage` / `SessionMessage` import 区补：

```java
import io.netty.handler.codec.mqtt.MqttVersion;
```

- [x] **Step 5: 运行测试，确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttProtocolCompatibilityTest test`
Expected: `BUILD SUCCESS`。

- [x] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MessageUtils.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/RetainMessage.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/SessionMessage.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttProtocolCompatibilityTest.java
git commit -m "refactor(v5): 按目标协议版本构造 PUBLISH，避免依赖编码器隐式丢弃属性"
```

---

## Task 7: SessionManager 生命周期

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/SessionManager.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/SessionEventSink.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ClientIdResolver.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ClientIdResolverTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`

- [x] **Step 1: 写 ClientIdResolver 失败测试**

```java
package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class ClientIdResolverTest {

    @Test
    void v5EmptyClientIdWithCleanStartGetsAssignedId() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_5, true,
                "jmqx-", new DefaultSessionRegistry());
        assertNotNull(result.clientId());
        assertEquals(result.clientId(), result.assignedClientId());
        assertNull(result.rejectCode());
    }

    @Test
    void v5EmptyClientIdWithoutCleanStartRejected() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_5, false,
                "jmqx-", new DefaultSessionRegistry());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                result.rejectCode());
    }

    @Test
    void v311EmptyClientIdWithoutCleanSessionRejected() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_3_1_1, false,
                "jmqx-", new DefaultSessionRegistry());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, result.rejectCode());
    }

    @Test
    void v311EmptyClientIdWithCleanSessionGetsInternalId() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_3_1_1, true,
                "jmqx-", new DefaultSessionRegistry());
        assertNotNull(result.clientId());
        assertNull(result.assignedClientId());
        assertNull(result.rejectCode());
    }

    @Test
    void v31EmptyClientIdRejected() {
        ClientIdResolver.Result result = ClientIdResolver.resolve("", MqttVersion.MQTT_3_1, true,
                "jmqx-", new DefaultSessionRegistry());
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, result.rejectCode());
    }
}
```

- [x] **Step 2: 运行测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ClientIdResolverTest test`
Expected: 编译失败，`ClientIdResolver` 不存在。

- [x] **Step 3: 实现 ClientIdResolver**

```java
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
```

- [x] **Step 4: 写 SessionManager 失败测试**

```java
package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultSessionManagerTest {

    private DefaultSessionManager manager(MqttConfiguration config) {
        return new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        });
    }

    private MqttConfiguration config() {
        MqttConfiguration config = new MqttConfiguration();
        config.setSessionExpirySweepIntervalMillis(10L);
        return config;
    }

    private ConnectRequest request(String clientId, boolean cleanStart, long expiry) {
        return new ConnectRequest(clientId, null, null, MqttVersion.MQTT_5.protocolLevel(),
                60, cleanStart, expiry, null);
    }

    @Test
    void newSessionThenResumeKeepsSubscription() {
        MqttConfiguration config = config();
        DefaultSessionManager manager = manager(config);
        MqttConnection first = MqttConnection.init(null, null);

        ConnectResult created = manager.connect(first, request("c1", false, 30));
        assertFalse(created.sessionPresent());
        MqttSession session = created.session();
        session.setStatus(SessionStatus.ONLINE);
        session.getTopics().add(new plus.jmqx.broker.mqtt.topic.SubscribeTopic(
                "t/1", MqttQoS.AT_MOST_ONCE, session));
        manager.detach(first);

        MqttConnection second = MqttConnection.init(null, null);
        ConnectResult resumed = manager.connect(second, request("c1", false, 30));
        assertTrue(resumed.sessionPresent());
        assertSame(session, resumed.session());
        assertEquals(1, resumed.session().getTopics().size());
        manager.shutdown();
    }

    @Test
    void cleanStartDestroysOldSession() {
        MqttConfiguration config = config();
        DefaultSessionManager manager = manager(config);
        MqttConnection first = MqttConnection.init(null, null);
        MqttSession old = manager.connect(first, request("c2", false, 30)).session();
        old.setStatus(SessionStatus.ONLINE);

        MqttConnection second = MqttConnection.init(null, null);
        ConnectResult result = manager.connect(second, request("c2", true, 30));
        assertFalse(result.sessionPresent());
        assertFalse(old == result.session());
        assertEquals(SessionStatus.ONLINE, result.session().getStatus());
        manager.shutdown();
    }

    @Test
    void normalDisconnectSchedulesExpiryAndClearsWill() {
        MqttConfiguration config = config();
        DefaultSessionManager manager = manager(config);
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = manager.connect(connection, request("c3", false, 30)).session();
        session.setWill(MqttSession.Will.builder().willTopic("w").willMessage(new byte[]{1}).build());
        session.setStatus(SessionStatus.ONLINE);

        manager.disconnect(session, (byte) 0x00, null);
        assertEquals(SessionStatus.OFFLINE, session.getStatus());
        assertEquals(null, session.getWill());
        manager.shutdown();
    }
}
```

- [x] **Step 5: 运行测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest test`
Expected: 编译失败，`DefaultSessionManager` 不存在。

- [x] **Step 6: 实现 SessionManager / DefaultSessionManager / SessionEventSink**

`SessionManager.java`:

```java
package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * MQTT 会话生命周期管理
 *
 * @author maxid
 * @since 2026/12/2
 */
public interface SessionManager {

    /**
     * 连接/恢复 session
     *
     * @param connection 网络连接
     * @param request    CONNECT 请求
     * @return 连接结果
     */
    ConnectResult connect(MqttConnection connection, ConnectRequest request);

    /**
     * 客户端 DISCONNECT
     *
     * @param session               会话
     * @param reasonCode            DISCONNECT 原因码
     * @param sessionExpiryOverride DISCONNECT 中的 Session Expiry（可空）
     */
    void disconnect(MqttSession session, byte reasonCode, Long sessionExpiryOverride);

    /**
     * 网络连接关闭
     *
     * @param connection 网络连接
     */
    void detach(MqttConnection connection);

    /**
     * 销毁会话
     *
     * @param session 会话
     * @param reason  销毁原因
     */
    void destroy(MqttSession session, DestroyReason reason);

    /**
     * 获取会话
     *
     * @param clientId 客户端 ID
     * @return 会话
     */
    MqttSession get(String clientId);

    /**
     * 会话数量
     *
     * @return 数量
     */
    int sessionCount();

    /**
     * 关闭调度器
     */
    void shutdown();

    /**
     * 销毁原因
     */
    enum DestroyReason {
        CLEAN_START,
        DISCONNECT,
        EXPIRED,
        /**
         * 集群其它节点通知同 clientId 已连接，本地会话被取代
         */
        CLUSTER_CLOSE
    }

    /**
     * 网络关闭原因
     */
    enum DetachReason {
        NORMAL_DISCONNECT,
        DISCONNECT_WITH_WILL,
        NETWORK_CLOSED
    }
}
```

`ConnectRequest.java`:

```java
package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * CONNECT 生命周期请求
 *
 * @param clientId               最终 clientId
 * @param assignedClientId       服务端分配 ID（可空）
 * @param username               用户名
 * @param protocolVersion        协议版本
 * @param keepalive              Keep Alive（秒）
 * @param cleanStart             cleanStart / cleanSession
 * @param sessionExpiryInterval  请求的会话过期（秒）
 * @param will                   遗愿（可空）
 * @author maxid
 * @since 2026/12/2
 */
public record ConnectRequest(String clientId, String assignedClientId, String username,
                             byte protocolVersion, long keepalive, boolean cleanStart,
                             long sessionExpiryInterval, MqttSession.Will will) {
}
```

`ConnectResult.java`:

```java
package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * CONNECT 生命周期结果
 *
 * @param session               会话
 * @param sessionPresent        是否恢复旧会话
 * @param assignedClientId      服务端分配 ID（可空）
 * @param sessionExpiryInterval 服务端最终采用的会话过期（秒）
 * @author maxid
 * @since 2026/12/2
 */
public record ConnectResult(MqttSession session, boolean sessionPresent,
                            String assignedClientId, long sessionExpiryInterval) {
}
```

`SessionEventSink.java`:

```java
package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * 会话关闭事件回调
 *
 * @author maxid
 * @since 2026/12/2
 */
@FunctionalInterface
public interface SessionEventSink {

    /**
     * 连接关闭时回调
     *
     * @param session 会话
     */
    void onClosed(MqttSession session);
}
```

`DefaultSessionManager.java`:

```java
package plus.jmqx.broker.mqtt.session;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ContextHolder;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.SubscribeTopicMessage;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.SessionRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/**
 * 默认会话生命周期管理
 *
 * @author maxid
 * @since 2026/12/2
 */
@Slf4j
public class DefaultSessionManager implements SessionManager {

    private final MqttConfiguration  config;
    private final SessionRegistry    sessionRegistry;
    private final TopicRegistry      topicRegistry;
    private final MessageRegistry    messageRegistry;
    private final ClusterRegistry    clusterRegistry;
    private final SessionEventSink   eventSink;
    private final ExpiryQueue        expiryQueue;
    private final ReentrantLock[]    locks = new ReentrantLock[256];

    public DefaultSessionManager(MqttConfiguration config, SessionRegistry sessionRegistry,
                                 TopicRegistry topicRegistry, MessageRegistry messageRegistry,
                                 ClusterRegistry clusterRegistry, SessionEventSink eventSink) {
        this.config = config;
        this.sessionRegistry = sessionRegistry;
        this.topicRegistry = topicRegistry;
        this.messageRegistry = messageRegistry;
        this.clusterRegistry = clusterRegistry;
        this.eventSink = eventSink;
        this.expiryQueue = new ExpiryQueue(
                config.getSessionExpirySweepIntervalMillis() == null ? 1000L : config.getSessionExpirySweepIntervalMillis(),
                config.getMaxExpiryTasksPerTick() == null ? 10000 : config.getMaxExpiryTasksPerTick());
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new ReentrantLock();
        }
    }

    @Override
    public ConnectResult connect(MqttConnection connection, ConnectRequest request) {
        String clientId = request.clientId();
        ReentrantLock lock = lock(clientId);
        lock.lock();
        try {
            MqttSession existing = sessionRegistry.get(clientId);
            if (existing != null && existing.getStatus() == SessionStatus.DESTROYED) {
                existing = null;
            }
            if (request.cleanStart() && existing != null) {
                destroyInternal(existing, DestroyReason.CLEAN_START);
                existing = null;
            }
            MqttSession session;
            boolean sessionPresent;
            if (existing != null) {
                expiryQueue.cancel(clientId, ExpiryQueue.TaskType.SESSION_EXPIRY);
                expiryQueue.cancel(clientId, ExpiryQueue.TaskType.WILL);
                if (existing.getStatus() == SessionStatus.ONLINE) {
                    takeover(existing, connection);
                }
                connection.attach(existing);
                existing.updateFromConnect(request);
                existing.setStatus(SessionStatus.ONLINE);
                session = existing;
                sessionPresent = true;
                MetricsManagerHolder.get().recordSessionResumed();
            } else {
                session = connection.currentSession();
                session.initFromConnect(request);
                connection.attach(session);
                sessionRegistry.registry(clientId, session);
                sessionPresent = false;
                MetricsManagerHolder.get().recordSessionCreated();
            }
            long capped = capExpiry(request.sessionExpiryInterval());
            session.setSessionExpiryInterval(capped);
            session.setConnectSessionExpiry(request.sessionExpiryInterval());
            session.setSessionPersistent(capped > 0);
            session.setAssignedClientId(request.assignedClientId());
            session.setWill(request.will());
            session.setExpireAt(0);
            if (clusterRegistry != null) {
                clusterRegistry.registerSession(clientId);
            }
            return new ConnectResult(session, sessionPresent, request.assignedClientId(), capped);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void disconnect(MqttSession session, byte reasonCode, Long sessionExpiryOverride) {
        if (session == null || session.getClientId() == null) {
            return;
        }
        ReentrantLock lock = lock(session.getClientId());
        lock.lock();
        try {
            if (sessionRegistry.get(session.getClientId()) != session) {
                return;
            }
            if (reasonCode == 0x00) {
                session.setWill(null);
            }
            if (sessionExpiryOverride != null) {
                if (session.getConnectSessionExpiry() == 0 && sessionExpiryOverride > 0) {
                    log.warn("invalid DISCONNECT session expiry for [{}]: CONNECT had 0", session.getClientId());
                } else {
                    session.setSessionExpiryInterval(capExpiry(sessionExpiryOverride));
                    session.setSessionPersistent(session.getSessionExpiryInterval() > 0);
                }
            }
            DetachReason reason = reasonCode == 0x00
                    ? DetachReason.NORMAL_DISCONNECT : DetachReason.DISCONNECT_WITH_WILL;
            detachInternal(session, reason);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void detach(MqttConnection connection) {
        if (connection == null) {
            return;
        }
        MqttSession session = connection.currentSession();
        if (session == null || session.getClientId() == null) {
            connection.close();
            return;
        }
        ReentrantLock lock = lock(session.getClientId());
        lock.lock();
        try {
            if (session.getMqttConnection() != connection) {
                return;
            }
            detachInternal(session, DetachReason.NETWORK_CLOSED);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void destroy(MqttSession session, DestroyReason reason) {
        if (session == null || session.getClientId() == null) {
            return;
        }
        ReentrantLock lock = lock(session.getClientId());
        lock.lock();
        try {
            destroyInternal(session, reason);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public MqttSession get(String clientId) {
        return sessionRegistry.get(clientId);
    }

    @Override
    public int sessionCount() {
        return sessionRegistry.counts() == null ? 0 : sessionRegistry.counts();
    }

    @Override
    public void shutdown() {
        expiryQueue.dispose();
    }

    private void detachInternal(MqttSession session, DetachReason reason) {
        if (session.getStatus() != SessionStatus.ONLINE) {
            return;
        }
        session.setStatus(SessionStatus.OFFLINE);
        session.setGeneration(session.getGeneration() + 1);
        session.clearConnectionState();

        long now = System.currentTimeMillis();
        long expirySeconds = session.getSessionExpiryInterval();
        long expiryAt = expirySeconds == Long.MAX_VALUE ? Long.MAX_VALUE : now + expirySeconds * 1000L;
        session.setExpireAt(expiryAt);

        if (reason != DetachReason.NORMAL_DISCONNECT && session.getWill() != null) {
            MqttSession.Will will = session.getWill();
            long willAt = now + will.getDelaySeconds() * 1000L;
            if (expiryAt != Long.MAX_VALUE) {
                willAt = Math.min(willAt, expiryAt);
            }
            if (willAt <= now) {
                publishWill(session);
                session.setWill(null);
            } else {
                scheduleWill(session, willAt);
            }
        }

        if (expiryAt == Long.MAX_VALUE) {
            // v3 永不 / v5 无过期：仅保留内存会话
        } else if (expirySeconds == 0) {
            if (session.getWill() != null) {
                publishWill(session);
                session.setWill(null);
            }
            destroyInternal(session, DestroyReason.DISCONNECT);
        } else {
            scheduleExpiry(session, expiryAt);
        }

        if (eventSink != null) {
            eventSink.onClosed(session);
        }
        MetricsManagerHolder.get().decrementConnections();
    }

    private void scheduleExpiry(MqttSession session, long deadline) {
        String clientId = session.getClientId();
        long generation = session.getGeneration();
        expiryQueue.schedule(clientId, ExpiryQueue.TaskType.SESSION_EXPIRY, deadline, () -> {
            ReentrantLock lock = lock(clientId);
            lock.lock();
            try {
                if (session.getGeneration() != generation
                        || session.getStatus() != SessionStatus.OFFLINE
                        || sessionRegistry.get(clientId) != session) {
                    return;
                }
                if (session.getWill() != null) {
                    publishWill(session);
                    session.setWill(null);
                }
                destroyInternal(session, DestroyReason.EXPIRED);
                MetricsManagerHolder.get().recordSessionExpired();
            } finally {
                lock.unlock();
            }
        });
    }

    private void scheduleWill(MqttSession session, long deadline) {
        String clientId = session.getClientId();
        long generation = session.getGeneration();
        expiryQueue.schedule(clientId, ExpiryQueue.TaskType.WILL, deadline, () -> {
            ReentrantLock lock = lock(clientId);
            lock.lock();
            try {
                if (session.getGeneration() != generation
                        || session.getStatus() != SessionStatus.OFFLINE
                        || sessionRegistry.get(clientId) != session) {
                    return;
                }
                if (session.getWill() != null) {
                    publishWill(session);
                    session.setWill(null);
                }
            } finally {
                lock.unlock();
            }
        });
    }

    private void publishWill(MqttSession session) {
        MqttSession.Will will = session.getWill();
        if (will == null || will.getWillTopic() == null) {
            return;
        }
        Set<SubscribeTopic> targets = topicRegistry.getSubscribesByTopic(will.getWillTopic(), will.getMqttQoS());
        if (targets.isEmpty()) {
            log.debug("no subscribers for will topic [{}], skip", will.getWillTopic());
            return;
        }
        byte[] payload = will.getWillMessage() == null ? new byte[0] : will.getWillMessage();
        for (SubscribeTopic target : targets) {
            MqttSession subscriber = target.getSession();
            if (subscriber.getStatus() != SessionStatus.ONLINE) {
                continue;
            }
            int packetId = target.getQoS() == MqttQoS.AT_MOST_ONCE ? 0 : subscriber.generateMessageId();
            if (packetId < 0) {
                continue;
            }
            MqttProperties properties = subscriber.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()
                    ? willProperties(will) : MqttProperties.NO_PROPERTIES;
            MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, target.getQoS(),
                    will.isRetain(), packetId, will.getWillTopic(),
                    Unpooled.wrappedBuffer(payload), properties);
            subscriber.write(message, target.getQoS().value() > 0);
        }
        MetricsManagerHolder.get().recordWillPublished();
    }

    private MqttProperties willProperties(MqttSession.Will will) {
        MqttProperties properties = new MqttProperties();
        if (will.getMessageExpiryInterval() > 0) {
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(),
                    will.getMessageExpiryInterval()));
        }
        if (will.getPayloadFormat() != null) {
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(),
                    will.getPayloadFormat().intValue()));
        }
        if (will.getContentType() != null) {
            properties.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), will.getContentType()));
        }
        if (will.getResponseTopic() != null) {
            properties.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), will.getResponseTopic()));
        }
        if (will.getCorrelationData() != null) {
            properties.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.CORRELATION_DATA.value(), will.getCorrelationData()));
        }
        if (will.getUserProperties() != null) {
            for (Map.Entry<String, String> entry : will.getUserProperties().entrySet()) {
                properties.add(new MqttProperties.UserProperty(entry.getKey(), entry.getValue()));
            }
        }
        return properties;
    }

    private void takeover(MqttSession session, MqttConnection newConnection) {
        MqttConnection old = session.getMqttConnection();
        if (old == null || old == newConnection) {
            return;
        }
        old.markSuperseded();
        // 接管窗口内先标记 OFFLINE，fan-out 走离线队列；新连接 attach 后由 CONNACK 后的补发送达
        session.setStatus(SessionStatus.OFFLINE);
        // Phase A：跨连接不恢复 QoS2 飞行态与重试表，接管时统一清理
        session.clearConnectionState();
        session.setWill(null);
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            old.writeAndClose(MqttMessageBuilder.disconnectMessage(
                    MqttReasonCodes.Disconnect.SESSION_TAKEN_OVER.byteValue()));
        } else {
            old.close();
        }
        if (eventSink != null) {
            eventSink.onClosed(session);
        }
        MetricsManagerHolder.get().decrementConnections();
    }

    private void destroyInternal(MqttSession session, DestroyReason reason) {
        if (session.getStatus() == SessionStatus.DESTROYED) {
            return;
        }
        String clientId = session.getClientId();
        expiryQueue.cancel(clientId, ExpiryQueue.TaskType.SESSION_EXPIRY);
        expiryQueue.cancel(clientId, ExpiryQueue.TaskType.WILL);

        MqttConnection current = session.getMqttConnection();
        boolean wasOnline = session.getStatus() == SessionStatus.ONLINE;
        if (current != null && wasOnline
                && (reason == DestroyReason.CLEAN_START || reason == DestroyReason.CLUSTER_CLOSE)) {
            // Clean Start / 集群取代在线旧连接：按协议先发 DISCONNECT 0x8E（内部已计指标与事件）
            takeover(session, null);
            wasOnline = false;
        } else if (current != null) {
            current.markSuperseded();
            session.setWill(null);
            current.close();
        }
        session.setMqttConnection(null);
        session.setConnection(null);

        sessionRegistry.close(session);
        Set<String> topicFilters = session.getTopics().stream()
                .map(SubscribeTopic::getTopicFilter)
                .collect(Collectors.toSet());
        topicRegistry.clear(session);
        session.getTopics().clear();
        topicFilters.forEach(this::clusterUnsubscribe);
        // 取出并清空离线队列
        messageRegistry.getSessionMessage(clientId);
        if (clusterRegistry != null) {
            clusterRegistry.unregisterSession(clientId);
        }
        session.setStatus(SessionStatus.DESTROYED);
        session.clearConnectionState();

        if (wasOnline) {
            if (eventSink != null) {
                eventSink.onClosed(session);
            }
            MetricsManagerHolder.get().decrementConnections();
        }
        log.info("mqtt session destroyed clientId={} reason={}", clientId, reason);
    }

    private void clusterUnsubscribe(String topicFilter) {
        if (clusterRegistry == null) {
            return;
        }
        MqttConfiguration.ClusterConfig clusterConfig = config.getClusterConfig();
        if (clusterConfig == null || !clusterConfig.isEnabled()) {
            return;
        }
        SubscribeTopicMessage message = new SubscribeTopicMessage(clusterConfig.getClusterId(), topicFilter, false);
        SchedulerTasks.subscribeOnCluster(contextHolder(),
                clusterRegistry.spreadPublishMessage(new ClusterMessage(message, ClusterMessage.ClusterEvent.SUBSCRIBE)))
                .subscribe();
    }

    private ContextHolder contextHolder() {
        return NamespaceContextHolder.get(config.getClusterConfig().getNamespace(),
                config.getClusterConfig().getNode());
    }

    private long capExpiry(long requested) {
        Long max = config.getMaxSessionExpiryInterval();
        if (max != null && max > 0 && requested != Long.MAX_VALUE && requested > max) {
            return max;
        }
        return requested;
    }

    private ReentrantLock lock(String clientId) {
        int hash = clientId == null ? 0 : clientId.hashCode();
        return locks[Math.floorMod(hash, locks.length)];
    }
}
```

> 实现提示：`destroyInternal` 对 `CLEAN_START` 的在线旧会话会先走 `takeover` 发 `DISCONNECT 0x8E`，事件与连接数指标只在 `takeover` 内计一次；`destroyInternal` 用 `wasOnline=false` 避免重复。

- [x] **Step 7: 运行测试，确认通过**

Run: `mvn -pl jmqx-broker -Dtest=ClientIdResolverTest,DefaultSessionManagerTest test`
Expected: `BUILD SUCCESS`。

- [x] **Step 8: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/
git commit -m "feat(v5): 增加 SessionManager、ClientIdResolver 与会话生命周期编排"
```

---

## Task 8: 上下文与传输层接入

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/AbstractReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/transport/receiver/impl/MqttReceiver.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/transport/receiver/impl/MqttsReceiver.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/transport/receiver/impl/MqttWsReceiver.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/transport/receiver/impl/MqttWssReceiver.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java`

- [x] **Step 1: 接入 ReceiveContext**

在 `ReceiveContext` 末尾追加：

```java
    /**
     * 会话生命周期管理
     *
     * @return 会话管理器
     */
    default SessionManager getSessionManager() {
        return null;
    }

    /**
     * 关闭上下文资源
     */
    default void shutdown() {
    }
```

补 import：

```java
import plus.jmqx.broker.mqtt.session.SessionManager;
```

- [x] **Step 2: AbstractReceiveContext 创建 SessionManager**

在字段区追加：

```java
    /**
     * 会话生命周期管理
     */
    private final SessionManager sessionManager;
```

在构造器末尾（`this.authExecutor = authExecutor();` 之后）追加：

```java
        this.sessionManager = sessionManager();
```

在类中追加：

```java
    /**
     * 创建会话生命周期管理
     *
     * @return 会话管理器
     */
    protected SessionManager sessionManager() {
        if (!(configuration instanceof MqttConfiguration mqttConfiguration)) {
            return null;
        }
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
                });
    }

    /**
     * 获取会话生命周期管理
     *
     * @return 会话管理器
     */
    @Override
    public SessionManager getSessionManager() {
        return sessionManager;
    }

    /**
     * 关闭上下文资源
     */
    @Override
    public void shutdown() {
        if (sessionManager != null) {
            sessionManager.shutdown();
        }
    }
```

补 import：

```java
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage;
import plus.jmqx.broker.mqtt.registry.impl.Event;
import plus.jmqx.broker.mqtt.session.DefaultSessionManager;
import plus.jmqx.broker.mqtt.session.SessionManager;
```

- [x] **Step 3: MqttReceiveContext 按当前会话分发**

把 `apply(MqttSession)` 替换为：

```java
    /**
     * 绑定连接并订阅其入站消息流
     *
     * @param connection 网络连接
     */
    public void apply(MqttConnection connection) {
        MqttSession session = connection.currentSession();
        if (session == null) {
            return;
        }
        session.registryDelayTcpClose();
        connection.getConnection().inbound()
                .receiveObject()
                .cast(MqttMessage.class)
                .onErrorContinue((err, msg) -> log.error("on message error {}", msg, err))
                .filter(mqttMessage -> mqttMessage.decoderResult().isSuccess())
                .subscribe(
                        mqttMessage -> {
                            // 连接已被接管/销毁时，currentSession 为 null 或不再是当前绑定；丢弃迟到入站消息
                            MqttSession current = connection.currentSession();
                            if (current == null || !connection.isCurrent(current)) {
                                return;
                            }
                            this.accept(connection,
                                    new MessageWrapper<>(mqttMessage, System.currentTimeMillis(), Boolean.FALSE));
                        },
                        err -> onInboundTerminalError(connection.currentSession(), err));
    }

    /**
     * 兼容旧入口
     *
     * @param session 会话
     */
    @Deprecated
    public void apply(MqttSession session) {
        if (session.getMqttConnection() != null) {
            apply(session.getMqttConnection());
        }
    }

    /**
     * 按连接当前会话分发
     *
     * @param connection 网络连接
     * @param message    消息包装
     */
    public void accept(MqttConnection connection, MessageWrapper<MqttMessage> message) {
        MqttSession session = connection.currentSession();
        if (session == null || !connection.isCurrent(session)) {
            return;
        }
        if (message.getMessage().fixedHeader().messageType() != MqttMessageType.CONNECT
                && session.getStatus() != SessionStatus.ONLINE) {
            // CONNECT 尚未完成或会话不在线：丢弃流水线报文
            return;
        }
        this.accept(session, message);
    }
```

补 import：

```java
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
```

`onInboundTerminalError` 增加 null 保护：

```java
    private void onInboundTerminalError(MqttSession session, Throwable err) {
        if (session == null) {
            return;
        }
        if (isBenignDisconnect(err)) {
            log.debug("Session inbound closed: clientId={}, {}", session.getClientId(), err.toString());
            return;
        }
        log.warn("Session inbound error: clientId={}", session.getClientId(), err);
    }
```

- [x] **Step 4: 四个 receiver 改用 MqttConnection.init**

在每个 receiver 的 `doOnConnection` 中：

```java
context.apply(plus.jmqx.broker.mqtt.channel.MqttConnection.init(
        connection, context.getTimeAckManager()));
```

（如已有 import，可直接 `MqttConnection.init(...)`。）

- [x] **Step 5: ClusterReceiver 关闭会话改走 SessionManager**

把 `ClusterReceiver` 中：

```java
Optional.ofNullable(context.getSessionRegistry().get(closeMqttMessage.getClientId()))
        .ifPresent(MqttSession::close);
```

替换为：

```java
Optional.ofNullable(context.getSessionRegistry().get(closeMqttMessage.getClientId()))
        .ifPresent(session -> {
            SessionManager manager = context.getSessionManager();
            if (manager != null) {
                manager.destroy(session, SessionManager.DestroyReason.CLUSTER_CLOSE);
            } else {
                session.close();
            }
        });
```

补 import：

```java
import plus.jmqx.broker.mqtt.session.SessionManager;
```

> 原因：`MqttSession.close()` 只清连接状态，不再负责注册中心/指标/事件；集群取代必须走 `SessionManager.destroy`。

- [x] **Step 6: 编译验证**

Run: `mvn -pl jmqx-broker -DskipTests compile`
Expected: `BUILD SUCCESS`。

- [x] **Step 7: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/transport/receiver/impl/ \
        jmqx-broker/src/main/java/plus/jmqx/broker/cluster/ClusterReceiver.java
git commit -m "feat(v5): 上下文与传输层接入 MqttConnection/SessionManager"
```

---

## Task 9: Raw MQTT 测试客户端与失败的网络测试

**Files:**
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SessionLifecycleTest.java`

- [x] **Step 1: 创建 RawMqttClient**

```java
package plus.jmqx.broker.support;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ReferenceCounted;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectPayload;
import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.resolver.NoopAddressResolverGroup;
import io.netty.util.ReferenceCountUtil;
import reactor.core.publisher.Flux;
import reactor.netty.Connection;
import reactor.netty.tcp.TcpClient;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Arrays;
import java.util.Iterator;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Predicate;

/**
 * raw Netty MQTT 测试客户端
 *
 * @author maxid
 * @since 2026/12/2
 */
public final class RawMqttClient implements AutoCloseable {

    private final int port;
    private final ConcurrentLinkedQueue<MqttMessage> inbox = new ConcurrentLinkedQueue<>();
    private Connection connection;
    private int packetId = 1;

    public RawMqttClient(int port) {
        this.port = port;
    }

    public MqttConnAckMessage connect(MqttVersion version, String clientId, boolean cleanStart,
                                      long sessionExpirySeconds, WillSpec will) {
        this.connection = TcpClient.create()
                .resolver(NoopAddressResolverGroup.INSTANCE)
                .remoteAddress(() -> new InetSocketAddress("127.0.0.1", port))
                .connectNow(Duration.ofSeconds(5));
        ensureMqttPipeline();
        Flux<MqttMessage> inbound = connection.inbound().receiveObject()
                .ofType(MqttMessage.class).publish().autoConnect();
        inbound.subscribe(this::onInbound);

        MqttProperties properties = new MqttProperties();
        if (sessionExpirySeconds > 0) {
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(),
                    (int) sessionExpirySeconds));
        }
        MqttProperties willProperties = new MqttProperties();
        if (will != null) {
            willProperties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL.value(), will.delaySeconds()));
            if (will.contentType() != null) {
                willProperties.add(new MqttProperties.StringProperty(
                        MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), will.contentType()));
            }
            if (will.userPropertyKey() != null) {
                willProperties.add(new MqttProperties.UserProperty(will.userPropertyKey(), will.userPropertyValue()));
            }
        }
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                version.protocolName(), version.protocolLevel(),
                false, false,
                will != null && will.retain(),
                will == null ? 0 : will.qos().value(),
                will != null, cleanStart, 60, properties);
        MqttConnectPayload payload = new MqttConnectPayload(
                clientId == null ? "" : clientId,
                willProperties,
                will == null ? null : will.topic(),
                will == null ? null : will.payload().getBytes(),
                null, null);
        MqttFixedHeader fixed = new MqttFixedHeader(
                MqttMessageType.CONNECT, false, MqttQoS.AT_MOST_ONCE, false, 10);
        writeAndFlush(new io.netty.handler.codec.mqtt.MqttConnectMessage(fixed, header, payload));
        MqttMessage ack = awaitMessage(msg -> msg instanceof MqttConnAckMessage, Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("CONNACK timeout");
        }
        return (MqttConnAckMessage) ack;
    }

    public void subscribe(String topic, MqttQoS qos) {
        MqttSubscribeMessage subscribe = io.netty.handler.codec.mqtt.MqttMessageBuilders.subscribe()
                .messageId(nextPacketId())
                .addSubscription(qos, topic)
                .build();
        writeAndFlush(subscribe);
        MqttSubAckMessage ack = (MqttSubAckMessage) awaitMessage(
                msg -> msg instanceof MqttSubAckMessage, Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("SUBACK timeout");
        }
    }

    public void publish(String topic, String payload, MqttQoS qos) {
        int messageId = qos == MqttQoS.AT_MOST_ONCE ? 0 : nextPacketId();
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, false, 0);
        MqttPublishVariableHeader header = new MqttPublishVariableHeader(topic, messageId);
        writeAndFlush(new MqttPublishMessage(fixed, header,
                Unpooled.wrappedBuffer(payload.getBytes())));
    }

    public MqttPublishMessage awaitPublish(Duration timeout) {
        MqttMessage message = awaitMessage(msg -> msg instanceof MqttPublishMessage, timeout);
        return (MqttPublishMessage) message;
    }

    public void disconnect(byte reasonCode) {
        writeAndFlush(MqttMessageBuilders.disconnect().reasonCode(reasonCode).build());
        close();
    }

    public void closeAbrupt() {
        if (connection != null && !connection.isDisposed()) {
            connection.disposeNow();
        }
    }

    @Override
    public void close() {
        if (connection != null && !connection.isDisposed()) {
            connection.disposeNow();
        }
    }

    private int nextPacketId() {
        return packetId++;
    }

    private void writeAndFlush(MqttMessage message) {
        connection.channel().writeAndFlush(message).syncUninterruptibly();
    }

    private void onInbound(MqttMessage message) {
        if (message instanceof MqttPublishMessage publish) {
            ByteBuf copy = publish.payload().copy();
            inbox.add(new MqttPublishMessage(publish.fixedHeader(), publish.variableHeader(), copy));
            ReferenceCountUtil.release(message);
        } else {
            inbox.add(message);
        }
    }

    private MqttMessage awaitMessage(Predicate<MqttMessage> predicate, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            for (Iterator<MqttMessage> it = inbox.iterator(); it.hasNext(); ) {
                MqttMessage message = it.next();
                if (predicate.test(message)) {
                    it.remove();
                    return message;
                }
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
        return null;
    }

    private void ensureMqttPipeline() {
        String bridge = "reactor.right.reactiveBridge";
        if (connection.channel().pipeline().get(bridge) != null) {
            if (connection.channel().pipeline().get(MqttEncoder.class) == null) {
                connection.channel().pipeline().addBefore(bridge, "mqttEncoder", MqttEncoder.INSTANCE);
            }
            if (connection.channel().pipeline().get(MqttDecoder.class) == null) {
                connection.channel().pipeline().addBefore(bridge, "mqttDecoder", new MqttDecoder(1024 * 1024));
            }
            addRetainHandler();
            return;
        }
        if (connection.channel().pipeline().get(MqttEncoder.class) == null) {
            connection.channel().pipeline().addFirst("mqttEncoder", MqttEncoder.INSTANCE);
        }
        if (connection.channel().pipeline().get(MqttDecoder.class) == null) {
            connection.channel().pipeline().addLast("mqttDecoder", new MqttDecoder(1024 * 1024));
        }
        addRetainHandler();
    }

    /**
     * 在解码器后保留 ByteBuf，避免 reactive bridge 自动释放导致测试读取失败
     */
    private void addRetainHandler() {
        if (connection.channel().pipeline().get("mqttRetainInbound") == null) {
            connection.channel().pipeline().addAfter("mqttDecoder", "mqttRetainInbound",
                    new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                            if (msg instanceof ReferenceCounted) {
                                ((ReferenceCounted) msg).retain();
                            }
                            ctx.fireChannelRead(msg);
                        }
                    });
        }
    }

    /**
     * Will 测试参数
     *
     * @param topic            主题
     * @param payload          负载
     * @param qos              QoS
     * @param retain           是否保留
     * @param delaySeconds     延迟秒数
     * @param contentType      Content Type
     * @param userPropertyKey  User Property key
     * @param userPropertyValue User Property value
     */
    public record WillSpec(String topic, String payload, MqttQoS qos, boolean retain,
                           long delaySeconds, String contentType,
                           String userPropertyKey, String userPropertyValue) {
    }
}
```

- [x] **Step 2: 创建网络测试（预期失败）**

```java
package plus.jmqx.broker.mqtt;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.mqtt.message.dispatch.PlatformDispatcher;
import plus.jmqx.broker.support.RawMqttClient;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MQTT 5 会话生命周期网络测试
 *
 * @author maxid
 * @since 2026/12/2
 */
@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
class Mqtt5SessionLifecycleTest {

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
        config.getClusterConfig().setNamespace("jmqx-v5-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config) {
        Bootstrap bootstrap = new Bootstrap(config, noopDispatcher());
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static PlatformDispatcher noopDispatcher() {
        return new PlatformDispatcher() {
            @Override
            public Mono<Void> onConnect(plus.jmqx.broker.mqtt.message.dispatch.ConnectMessage message) {
                return Mono.empty();
            }

            @Override
            public Mono<Void> onDisconnect(plus.jmqx.broker.mqtt.message.dispatch.DisconnectMessage message) {
                return Mono.empty();
            }

            @Override
            public Mono<Void> onConnectionLost(plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage message) {
                return Mono.empty();
            }

            @Override
            public Mono<Void> onPublish(plus.jmqx.broker.mqtt.message.dispatch.PublishMessage message) {
                return Mono.empty();
            }
        };
    }

    private static void assertPayload(MqttPublishMessage message, String expected) {
        ByteBuf payload = message.payload();
        byte[] bytes = new byte[payload.readableBytes()];
        payload.readBytes(bytes);
        payload.resetReaderIndex();
        assertEquals(expected, new String(bytes, StandardCharsets.UTF_8));
        ReferenceCountUtil.release(message);
    }

    @Test
    void cleanStartFalseResumesSubscription() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = first.connect(MqttVersion.MQTT_5, "resume-1", false, 30, null);
            assertFalse(ack.variableHeader().isSessionPresent());
            first.subscribe("session/resume", MqttQoS.AT_MOST_ONCE);
            first.disconnect((byte) 0x00);
        }
        try (RawMqttClient second = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = second.connect(MqttVersion.MQTT_5, "resume-1", false, 30, null);
            assertTrue(ack.variableHeader().isSessionPresent());
            publisher.connect(MqttVersion.MQTT_5, "resume-pub", true, 0, null);
            publisher.publish("session/resume", "hello", MqttQoS.AT_MOST_ONCE);
            MqttPublishMessage message = second.awaitPublish(TIMEOUT);
            assertNotNull(message);
            assertPayload(message, "hello");
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void cleanStartTrueDropsSubscription() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            first.connect(MqttVersion.MQTT_5, "clean-1", false, 30, null);
            first.subscribe("session/clean", MqttQoS.AT_MOST_ONCE);
            first.disconnect((byte) 0x00);
        }
        try (RawMqttClient second = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = second.connect(MqttVersion.MQTT_5, "clean-1", true, 30, null);
            assertFalse(ack.variableHeader().isSessionPresent());
            publisher.connect(MqttVersion.MQTT_5, "clean-pub", true, 0, null);
            publisher.publish("session/clean", "gone", MqttQoS.AT_MOST_ONCE);
            assertNull(second.awaitPublish(Duration.ofMillis(500)));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void sessionExpiryDropsOfflineQueue() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "expire-1", false, 1, null);
            subscriber.subscribe("session/expire", MqttQoS.AT_LEAST_ONCE);
            subscriber.disconnect((byte) 0x00);

            publisher.connect(MqttVersion.MQTT_5, "expire-pub", true, 0, null);
            publisher.publish("session/expire", "queued", MqttQoS.AT_LEAST_ONCE);
            Thread.sleep(1800);

            RawMqttClient reconnect = new RawMqttClient(config.getPort());
            MqttConnAckMessage ack = reconnect.connect(MqttVersion.MQTT_5, "expire-1", false, 30, null);
            assertFalse(ack.variableHeader().isSessionPresent());
            assertNull(reconnect.awaitPublish(Duration.ofMillis(500)));
            reconnect.close();
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void willDelayCancelledByReconnect() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            subscriber.connect(MqttVersion.MQTT_5, "will-sub-1", true, 0, null);
            subscriber.subscribe("will/topic", MqttQoS.AT_MOST_ONCE);

            willClient.connect(MqttVersion.MQTT_5, "will-client-1", false, 30,
                    new RawMqttClient.WillSpec("will/topic", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 1, null, null, null));
            willClient.closeAbrupt();

            Thread.sleep(300);
            RawMqttClient reconnected = new RawMqttClient(config.getPort());
            reconnected.connect(MqttVersion.MQTT_5, "will-client-1", false, 30, null);
            Thread.sleep(1500);
            assertNull(subscriber.awaitPublish(Duration.ofMillis(300)));
            reconnected.close();
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

    @Test
    void willDelayPublishesAfterDelay() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            subscriber.connect(MqttVersion.MQTT_5, "will-sub-2", true, 0, null);
            subscriber.subscribe("will/delay", MqttQoS.AT_MOST_ONCE);

            willClient.connect(MqttVersion.MQTT_5, "will-client-2", false, 30,
                    new RawMqttClient.WillSpec("will/delay", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 1, "text/plain", "tenant", "t1"));
            willClient.closeAbrupt();

            assertNull(subscriber.awaitPublish(Duration.ofMillis(300)));
            MqttPublishMessage message = subscriber.awaitPublish(Duration.ofSeconds(3));
            assertNotNull(message);
            assertPayload(message, "gone");
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

    @Test
    void normalDisconnectDoesNotPublishWill() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            subscriber.connect(MqttVersion.MQTT_5, "will-sub-3", true, 0, null);
            subscriber.subscribe("will/normal", MqttQoS.AT_MOST_ONCE);

            willClient.connect(MqttVersion.MQTT_5, "will-client-3", false, 30,
                    new RawMqttClient.WillSpec("will/normal", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 0, null, null, null));
            willClient.disconnect((byte) 0x00);
            assertNull(subscriber.awaitPublish(Duration.ofMillis(500)));
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

    @Test
    void disconnectWithWillReasonPublishesWill() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            subscriber.connect(MqttVersion.MQTT_5, "will-sub-4", true, 0, null);
            subscriber.subscribe("will/reason", MqttQoS.AT_MOST_ONCE);

            willClient.connect(MqttVersion.MQTT_5, "will-client-4", false, 30,
                    new RawMqttClient.WillSpec("will/reason", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 0, null, null, null));
            willClient.disconnect((byte) 0x04);
            MqttPublishMessage message = subscriber.awaitPublish(Duration.ofSeconds(3));
            assertNotNull(message);
            assertPayload(message, "gone");
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

    @Test
    void assignedClientIdentifierIsReturnedAndResumable() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = first.connect(MqttVersion.MQTT_5, "", true, 30, null);
            MqttProperties properties = ack.variableHeader().properties();
            String assigned = ((MqttProperties.StringProperty) properties.getProperty(
                    MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value())).value();
            assertNotNull(assigned);
            first.subscribe("assigned/topic", MqttQoS.AT_MOST_ONCE);
            first.disconnect((byte) 0x00);

            RawMqttClient second = new RawMqttClient(config.getPort());
            MqttConnAckMessage secondAck = second.connect(MqttVersion.MQTT_5, assigned, false, 30, null);
            assertTrue(secondAck.variableHeader().isSessionPresent());
            second.close();
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void v311SessionPresentTracksCleanSession() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient first = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = first.connect(MqttVersion.MQTT_3_1_1, "v3-resume", false, 0, null);
            assertFalse(ack.variableHeader().isSessionPresent());
            first.subscribe("v3/topic", MqttQoS.AT_MOST_ONCE);
            first.disconnect((byte) 0x00);
        }
        try (RawMqttClient second = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = second.connect(MqttVersion.MQTT_3_1_1, "v3-resume", false, 0, null);
            assertTrue(ack.variableHeader().isSessionPresent());
            second.disconnect((byte) 0x00);
        }
        try (RawMqttClient clean = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = clean.connect(MqttVersion.MQTT_3_1_1, "v3-resume", true, 0, null);
            assertFalse(ack.variableHeader().isSessionPresent());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void emptyClientIdRulesPerProtocol() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try {
            try (RawMqttClient v5 = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = v5.connect(MqttVersion.MQTT_5, "", false, 0, null);
                assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID,
                        ack.variableHeader().connectReturnCode());
            }
            try (RawMqttClient v311 = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = v311.connect(MqttVersion.MQTT_3_1_1, "", false, 0, null);
                assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                        ack.variableHeader().connectReturnCode());
            }
            try (RawMqttClient v31 = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = v31.connect(MqttVersion.MQTT_3_1, "", true, 0, null);
                assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                        ack.variableHeader().connectReturnCode());
            }
            // v3.1.1 空 clientId + cleanSession=1：允许连接（服务端内部生成 ID）
            try (RawMqttClient v311Clean = new RawMqttClient(config.getPort())) {
                MqttConnAckMessage ack = v311Clean.connect(MqttVersion.MQTT_3_1_1, "", true, 0, null);
                assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED,
                        ack.variableHeader().connectReturnCode());
                v311Clean.disconnect((byte) 0x00);
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void willDelayClampedBySessionExpiry() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        RawMqttClient subscriber = new RawMqttClient(config.getPort());
        RawMqttClient willClient = new RawMqttClient(config.getPort());
        try {
            subscriber.connect(MqttVersion.MQTT_5, "will-sub-5", true, 0, null);
            subscriber.subscribe("will/clamp", MqttQoS.AT_MOST_ONCE);

            willClient.connect(MqttVersion.MQTT_5, "will-client-5", false, 1,
                    new RawMqttClient.WillSpec("will/clamp", "gone", MqttQoS.AT_MOST_ONCE,
                            false, 10, null, null, null));
            willClient.closeAbrupt();

            assertNull(subscriber.awaitPublish(Duration.ofMillis(300)));
            // session expiry=1s，Will delay=10s：应在会话过期时（约 1s）发布，而不是 10s
            MqttPublishMessage message = subscriber.awaitPublish(Duration.ofSeconds(3));
            assertNotNull(message);
            assertPayload(message, "gone");
        } finally {
            subscriber.close();
            willClient.close();
            broker.shutdown();
        }
    }

    @Test
    void expiredSessionLeavesNoRegistryResidue() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "residue-1", false, 1, null);
            subscriber.subscribe("residue/topic", MqttQoS.AT_LEAST_ONCE);
            subscriber.disconnect((byte) 0x00);

            publisher.connect(MqttVersion.MQTT_5, "residue-pub", true, 0, null);
            publisher.publish("residue/topic", "queued", MqttQoS.AT_LEAST_ONCE);
            Thread.sleep(1800);

            plus.jmqx.broker.mqtt.context.ReceiveContext<?> context =
                    plus.jmqx.broker.mqtt.context.NamespaceContextHolder.get(
                            config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode())
                            .getContext();
            assertNotNull(context);
            assertNull(context.getSessionRegistry().get("residue-1"));
            assertTrue(context.getTopicRegistry()
                    .getSubscribesByTopic("residue/topic", MqttQoS.AT_LEAST_ONCE).isEmpty());
            assertTrue(context.getMessageRegistry().getSessionMessage("residue-1").isEmpty());
        } finally {
            broker.shutdown();
        }
    }
}
```

- [x] **Step 3: 运行网络测试，确认失败**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test`
Expected: 多数用例失败（会话生命周期尚未接入 ConnectProcessor）。保留失败输出作为后续任务的验收基线。

- [x] **Step 4: 提交测试脚手架**

```bash
git add jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5SessionLifecycleTest.java
git commit -m "test(v5): 增加 raw Netty 会话生命周期网络测试"
```

---

## Task 10: ConnectProcessor 接入 SessionManager

> **审查补充（Task 7 交接，必须在实现本任务时落实）**
> 1. 鉴权前的 UNIQUE / KICK 保护期检查存在 TOCTOU（鉴权 offload 期间旧会话可能重新上线）。
>    必须在 `DefaultSessionManager.connect` 的 clientId 分段锁内复核 ConnectMode：
>    若 `existing != null && existing.getStatus() == ONLINE` 且
>    `mode == UNIQUE` 或（`mode == KICK` 且 `now - existing.getConnectTime() <= notKickSeconds*1000`），
>    抛出新增的 `SessionManager.ConnectRejectedException(byte reasonCode)`（或等价的受控拒绝信号）。
>    `ConnectProcessor` 捕获该异常并发送 CONNACK 后关闭连接：v3 使用
>    `CONNECTION_REFUSED_IDENTIFIER_REJECTED`；v5 若走现有 `MqttMessageBuilder` 映射会得到 0x85
>    （Client Identifier Not Valid），如需 0x89（Server Busy）必须在异常中携带具体 reason code 并直接构造 CONNACK。
>    预检查仍保留为快速路径，锁内复核为最终判定。
> 2. 每 TCP 只允许一次 CONNECT：`MqttConnection.tryReserveConnect()` 以 CAS 原子预留，
>    `DefaultSessionManager.connect` 在入口先行预留，失败即关闭连接并抛 `IllegalStateException`；
>    placeholder 状态必须为 INIT 作为二次校验。`ConnectProcessor` 不得在一次连接内重复调用 `connect`。
> 3. `MqttMessageDispatcher.initSession` 只对 INIT 占位会话写入 clientId/username，第二次 CONNECT 不会改键。
> 4. keepalive 读空闲回调只调用 `current.close()`，由本任务注册的 `onDispose(detach)` 执行 `SessionManager.detach`
>    （连接此时已 dispose，满足 `clearConnectionState` 前置条件）。
> 5. `parseWill` 的 `WILL_DELAY_INTERVAL` 必须使用 `getUnsignedInt`（0xFFFFFFFF 是合法最大延迟）；
>    `PUBLICATION_EXPIRY_INTERVAL` 保留 `getInt` 原样（-1 表示 0xFFFFFFFF，`willProperties` 以 `!= 0` 编码）。
> 6. DISCONNECT 处理调用 4 参 `disconnect(session, reasonCode, expiryOverride, wrapper.getGeneration())`，
>    由 SessionManager 在锁内按 generation 丢弃已入队的旧连接迟到报文。
> 7. ACL/Auth offload 的异步续作（如 `SubscribeProcessor.applySubscribeResult`）可能在会话 destroy 后执行；
>    `processWrapper` 的 generation/DESTROYED 栅栏覆盖不到这些续作。续作入口必须复核
>    `session.getStatus()` 与 `sessionRegistry.get(clientId) == session`，不匹配则丢弃并释放 payload。
> 8. `connect` 成功返回后立即 `incrementConnections()`，再检查 `connection.active()`；若已关闭则
>    `detach(connection)` 配对递减并返回，不派发 onConnect。
> 9. 本地 KICK 必须走 `SessionManager.connect` 的 takeover（markSuperseded + detachSession + generation++），
>    删除旧的 `takeOverSession` 直关路径；keepalive 读空闲只关闭 TCP，由 `onDispose(detach)` 统一处理。
>    旧 `close()` 删除后，CLUSTER_CLOSE 与旧关闭路径的并发双计窗口自然收敛。
> 10. `ConnectProcessor.afterAuthenticated` 必须捕获 `SessionManager.ConnectRejectedException`：v3 映射
>     `CONNECTION_REFUSED_IDENTIFIER_REJECTED`（0x02），v5 使用异常携带的 reason code（默认 0x85），
>     发送 CONNACK 后关闭连接，不能把异常抛给 dispatcher。
> 11. 注册 `onDispose(detach)` 之后必须再做一次 `connection.active()` 检查；若连接已关闭，调用
>     `detach(connection)` 回滚绑定并直接 return，禁止继续派发 onConnect / 写 CONNACK。
> 12. `DefaultSessionManagerTest.config()` 默认改为 `KICK + notKickSeconds=0`，否则锁内复核会让既有
>     takeover 用例在默认 UNIQUE 下被拒绝；同时新增 UNIQUE 与 KICK 保护期拒绝的单测（断言
>     `ConnectRejectedException.reasonCode()` 为 0x85）。`notKickSeconds <= 0` 必须解释为“无保护期”，
>     快速路径与锁内复核都要显式判断 `notKickSeconds > 0`，避免同毫秒重连被 `<= 0` 误拒。
> 13. Task 9 复审跟进（测试先行提交）：`awaitPubAck` 校验 v5 PUBACK reason code >= 0x80；
>     `awaitSessionAbsent` 在 context 缺失时断言失败并输出 status/expireAt/now；`subscribe` 校验
>     granted QoS 数量；两个过期用例在 `awaitSessionAbsent` 前轮询断言离线队列已入队（初始
>     session expiry 调到 3s 留出观察窗口）；`normalDisconnectDoesNotPublishWill` 增加控制消息正控。

**Files:**
- Rewrite: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/SessionManager.java`（ConnectRejectedException + 锁内复核契约）
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`（锁内 ConnectMode 复核）

- [x] **Step 1: 重写 ConnectProcessor**

用下面内容整体替换 `ConnectProcessor.java`：

```java
package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectPayload;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import plus.jmqx.broker.config.ConnectMode;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.MqttReceiveContext;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.CloseMqttMessage;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectMessage;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.SessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.Event;
import plus.jmqx.broker.mqtt.session.ClientIdResolver;
import plus.jmqx.broker.mqtt.session.ConnectRequest;
import plus.jmqx.broker.mqtt.session.ConnectResult;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;
import plus.jmqx.broker.util.TokenBucketRateLimiter;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * CONNECT 消息流程处理
 *
 * @author maxid
 * @since 2025/4/9 16:29
 */
@Slf4j
public class ConnectProcessor extends NamespceMessageProcessor<MqttConnectMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    private static final int MILLI_SECOND_PERIOD = 1_000;

    private volatile TokenBucketRateLimiter rateLimiter;

    static {
        MESSAGE_TYPES.add(MqttMessageType.CONNECT);
    }

    @Override
    public List<MqttMessageType> getMqttMessageTypes() {
        return MESSAGE_TYPES;
    }

    @Override
    public Class<ConnectMessageType> getMessageType() {
        return ConnectMessageType.class;
    }

    @Override
    public void process(MessageWrapper<MqttConnectMessage> wrapper, MqttSession session, ContextView view) {
        MqttConnectMessage message = wrapper.getMessage();
        MqttReceiveContext context = (MqttReceiveContext) view.get(ReceiveContext.class);
        MqttConnectVariableHeader header = message.variableHeader();
        MqttConnectPayload payload = message.payload();
        byte mqttVersion = (byte) header.version();

        if (!supportedVersion(mqttVersion)) {
            dispatchConnectionLost(session, context, SessionStatus.INIT);
            rejected(session, mqttVersion, MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION);
            return;
        }

        MqttVersion version = MqttVersion.fromProtocolNameAndLevel(header.name(), mqttVersion);
        ClientIdResolver.Result idResult = ClientIdResolver.resolve(payload.clientIdentifier(), version,
                header.isCleanSession(), context.getConfiguration().getAssignedClientIdPrefix(),
                context.getSessionRegistry());
        if (idResult.rejectCode() != null) {
            dispatchConnectionLost(session, context, SessionStatus.INIT);
            rejected(session, mqttVersion, idResult.rejectCode());
            return;
        }
        String clientId = idResult.clientId();
        String assignedClientId = idResult.assignedClientId();

        // UNIQUE / KICK 保护期快速拒绝；KICK 的实际接管在鉴权成功后由 SessionManager 执行
        MqttSession existing = context.getSessionRegistry().get(clientId);
        if (existing != null && existing.getStatus() == SessionStatus.ONLINE) {
            ConnectMode mode = context.getConfiguration().getConnectMode();
            boolean withinProtection = mode == ConnectMode.KICK
                    && System.currentTimeMillis() - existing.getConnectTime()
                    <= context.getConfiguration().getNotKickSeconds() * 1000L;
            if (mode == ConnectMode.UNIQUE || withinProtection) {
                dispatchConnectionLost(session, context, SessionStatus.INIT);
                rejected(session, mqttVersion, MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED);
                return;
            }
        }

        Integer rateLimit = context.getConfiguration().getConnectionRateLimit();
        if (rateLimit != null && rateLimit > 0) {
            if (rateLimiter == null) {
                synchronized (this) {
                    if (rateLimiter == null) {
                        rateLimiter = new TokenBucketRateLimiter(rateLimit);
                    }
                }
            }
            if (!rateLimiter.tryAcquire()) {
                log.warn("connection rate limit ({}/s) exceeded for [{}]", rateLimit, clientId);
                MetricsManagerHolder.get().recordDroppedMessage("rate_limit");
                rejected(session, mqttVersion, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
                return;
            }
        }

        String username = payload.userName();
        byte[] password = payload.passwordInBytes();
        if (!context.getAuthExecutor().requiresOffload()) {
            if (!context.getAuthExecutor().authInline(clientId, username, password)) {
                session.setStatus(SessionStatus.AUTH_FAILED);
                dispatchConnectionLost(session, context, SessionStatus.AUTH_FAILED);
                rejected(session, mqttVersion, MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
                return;
            }
            afterAuthenticated(message, session, context, header, payload, clientId, assignedClientId,
                    username, mqttVersion);
            return;
        }
        context.getAuthExecutor().execute(clientId, username, password)
                .thenAccept(passed -> scheduleOnControl(() -> {
                    if (!passed) {
                        session.setStatus(SessionStatus.AUTH_FAILED);
                        dispatchConnectionLost(session, context, SessionStatus.AUTH_FAILED);
                        rejected(session, mqttVersion, MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
                        return;
                    }
                    afterAuthenticated(message, session, context, header, payload, clientId, assignedClientId,
                            username, mqttVersion);
                }));
    }

    private void afterAuthenticated(MqttConnectMessage message, MqttSession placeholder, MqttReceiveContext context,
                                    MqttConnectVariableHeader header, MqttConnectPayload payload,
                                    String clientId, String assignedClientId, String username, byte mqttVersion) {
        placeholder.disposableClose();

        // 连接准入：新 clientId 才占用连接容量；恢复已有会话（含离线）不重复占位
        SessionRegistry registry = context.getSessionRegistry();
        if (registry.get(clientId) == null
                && registry instanceof DefaultSessionRegistry dsr && !dsr.hasCapacity()) {
            log.warn("max connections reached ({}), rejecting [{}]", dsr.getMaxConnections(), clientId);
            MetricsManagerHolder.get().recordDroppedMessage("max_connections");
            rejected(placeholder, mqttVersion, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
            return;
        }

        MqttConnection connection = placeholder.getMqttConnection();
        if (connection == null || !connection.active()) {
            // 鉴权/排队期间 TCP 已断开，不再注册会话
            return;
        }
        MqttSession.Will will = parseWill(header, payload);
        long requestedExpiry = resolveSessionExpiry(header, mqttVersion, context.getConfiguration());
        ConnectRequest request = new ConnectRequest(clientId, assignedClientId, username, mqttVersion,
                header.keepAliveTimeSeconds(), header.isCleanSession(), requestedExpiry, will);
        ConnectResult result = context.getSessionManager().connect(connection, request);
        MqttSession session = result.session();
        // connect 成功即计一次连接；若随后发现 TCP 已关闭，detach 会配对递减（净额 0）
        MetricsManagerHolder.get().incrementConnections();
        if (connection.getConnection() != null && !connection.active()) {
            // 鉴权/并发 CONNECT 期间 TCP 已关闭：回滚绑定，避免留下 ONLINE 幽灵会话
            context.getSessionManager().detach(connection);
            return;
        }

        MqttConfiguration mqttConfig = context.getConfiguration();
        if (mqttConfig.getMaxInflightQos2() != null && mqttConfig.getMaxInflightQos2() > 0) {
            session.setMaxInflightQos2(mqttConfig.getMaxInflightQos2());
        }

        long idleTimeout = (long) header.keepAliveTimeSeconds() * MILLI_SECOND_PERIOD << 1;
        if (idleTimeout > 0 && session.getConnection() != null) {
            session.getConnection().onReadIdle(idleTimeout, () -> {
                MqttConnection current = session.getMqttConnection();
                if (current != null) {
                    // 关闭 TCP，由下方 onDispose(detach) 统一走 SessionManager.detach：
                    // 此时连接已 dispose，满足 clearConnectionState 的前置条件，且 detach 的绑定校验可防重复
                    current.close();
                }
            });
        }

        CloseMqttMessage closeMqttMessage = new CloseMqttMessage();
        closeMqttMessage.setClientId(clientId);
        SchedulerTasks.subscribeOnCluster(contextHolder(),
                        context.getClusterRegistry().spreadPublishMessage(new ClusterMessage(closeMqttMessage)))
                .subscribe();

        MqttConnection current = session.getMqttConnection();
        if (current != null) {
            current.onDispose(c -> context.getSessionManager().detach(c));
        }

        if (assignedClientId != null) {
            MetricsManagerHolder.get().recordAssignedClientId();
        }
        context.getEventRegistry().registry(Event.CONNECT, session, message, context);
        context.dispatch(d -> d.onConnect(toConnectMessage(session, header))
                .subscribeOn(contextHolder().getDispatchScheduler())
                .subscribe());
        ok(session, context, mqttVersion, result);
    }

    private boolean supportedVersion(byte mqttVersion) {
        return MqttVersion.MQTT_3_1.protocolLevel() == mqttVersion
                || MqttVersion.MQTT_3_1_1.protocolLevel() == mqttVersion
                || MqttVersion.MQTT_5.protocolLevel() == mqttVersion;
    }

    private MqttSession.Will parseWill(MqttConnectVariableHeader header, MqttConnectPayload payload) {
        if (!header.isWillFlag()) {
            return null;
        }
        MqttProperties properties = payload.willProperties();
        return MqttSession.Will.builder()
                .isRetain(header.isWillRetain())
                .willTopic(payload.willTopic())
                .willMessage(payload.willMessageInBytes())
                .mqttQoS(MqttQoS.valueOf(header.willQos()))
                .delaySeconds(Optional.ofNullable(MqttPropertiesUtils.getUnsignedInt(properties,
                        MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL)).orElse(0L))
                .messageExpiryInterval(MqttPropertiesUtils.getInt(properties,
                        MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL, 0))
                .payloadFormat(MqttPropertiesUtils.getByte(properties,
                        MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR))
                .contentType(MqttPropertiesUtils.getString(properties,
                        MqttProperties.MqttPropertyType.CONTENT_TYPE))
                .responseTopic(MqttPropertiesUtils.getString(properties,
                        MqttProperties.MqttPropertyType.RESPONSE_TOPIC))
                .correlationData(MqttPropertiesUtils.getBinary(properties,
                        MqttProperties.MqttPropertyType.CORRELATION_DATA))
                .userProperties(MqttPropertiesUtils.getUserProperties(properties))
                .build();
    }

    private long resolveSessionExpiry(MqttConnectVariableHeader header, byte mqttVersion, MqttConfiguration config) {
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
            Long value = MqttPropertiesUtils.getUnsignedInt(header.properties(),
                    MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL);
            return value == null ? 0L : value;
        }
        if (header.isCleanSession()) {
            return 0L;
        }
        Long configured = config.getV3SessionExpirySeconds();
        return configured != null && configured > 0 ? configured : Long.MAX_VALUE;
    }

    private void ok(MqttSession session, MqttReceiveContext context, byte mqttVersion, ConnectResult result) {
        MqttProperties extra = new MqttProperties();
        if (result.assignedClientId() != null) {
            extra.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value(), result.assignedClientId()));
        }
        if (result.sessionExpiryInterval() != session.getConnectSessionExpiry()
                && result.sessionExpiryInterval() != Long.MAX_VALUE) {
            extra.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(),
                    (int) result.sessionExpiryInterval()));
        }
        // MQTT 3.1 的 CONNACK byte1 bit0 是保留位，不写 sessionPresent
        boolean sessionPresent = result.sessionPresent()
                && mqttVersion != MqttVersion.MQTT_3_1.protocolLevel();
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, mqttVersion,
                sessionPresent, extra.isEmpty() ? null : extra);
        session.write(ack, false);
        sendOfflineMessage(context.getMessageRegistry(), session);
    }

    private void sendOfflineMessage(MessageRegistry messageRegistry, MqttSession session) {
        Optional.ofNullable(messageRegistry.getSessionMessage(session.getClientId()))
                .ifPresent(messages -> messages.forEach(msg ->
                        session.write(msg.toPublishMessage(session), msg.getQos() > 0)));
    }

    private void rejected(MqttSession session, byte mqttVersion, MqttConnectReturnCode code) {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(code, mqttVersion, false, null);
        MqttConnection current = session.getMqttConnection();
        if (current != null) {
            // flush 完成后再关闭，避免客户端收不到拒绝 CONNACK
            current.writeAndClose(ack);
        } else {
            session.write(ack, false);
            session.close();
        }
    }

    private void dispatchConnectionLost(MqttSession session, MqttReceiveContext context, SessionStatus status) {
        context.dispatch(d -> d.onConnectionLost(ConnectionLostMessage.builder()
                        .clientId(session.getClientId())
                        .username(session.getUsername())
                        .status(status)
                        .build())
                .subscribeOn(contextHolder().getDispatchScheduler())
                .subscribe());
    }

    static ConnectMessage toConnectMessage(MqttSession session, MqttConnectVariableHeader header) {
        return ConnectMessage.builder()
                .clientId(session.getClientId())
                .username(session.getUsername())
                .protocolName(header.name())
                .version(header.version())
                .keepAlive(header.keepAliveTimeSeconds())
                .build();
    }
}
```

- [x] **Step 2: 编译并运行网络测试**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test`
Expected: 大部分用例通过；若失败，按失败用例修正 `ConnectProcessor`/`SessionManager`，不要放宽断言。

- [x] **Step 3: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/SessionManager.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java
git commit -m "feat(v5): CONNECT 接入会话生命周期、Clean Start 与 Assigned Client ID"
```

---

## Task 11: CommonProcessor DISCONNECT 属性与原因码

> **审查补充（Task 8 交接）**：`DefaultSessionManager.detachInternal` 在 `generation++` 之前应先对当前连接
> `markSuperseded()` + `detachSession()`，再清理/推进代际，缩小迟到报文采样窗口；`destroyInternal` 的非 takeover
> 分支同理（把顶部 generation++ 移到 mark/detach 之后；takeover 分支由 takeover 自行处理）。

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`

- [x] **Step 1: 替换 DISCONNECT 分支**

把 `case DISCONNECT:` 到 `break;` 替换为：

```java
            case DISCONNECT:
                byte reasonCode = 0x00;
                MqttProperties disconnectProperties = MqttProperties.NO_PROPERTIES;
                Object variableHeader = message.variableHeader();
                if (variableHeader instanceof MqttReasonCodeAndPropertiesVariableHeader header) {
                    reasonCode = header.reasonCode();
                    disconnectProperties = header.properties();
                }
                Long expiryOverride = MqttPropertiesUtils.getUnsignedInt(
                        disconnectProperties, MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL);
                Connection tcpConnection = session.getConnection();
                plus.jmqx.broker.mqtt.session.SessionManager sessionManager = context.getSessionManager();
                if (sessionManager != null) {
                    // 传入消息入队时的 generation：被接管连接的迟到 DISCONNECT 会在锁内被丢弃
                    sessionManager.disconnect(session, reasonCode, expiryOverride, wrapper.getGeneration());
                } else {
                    session.setWill(null);
                }
                context.dispatch(d -> d.onDisconnect(DisconnectMessage.builder()
                                .clientId(session.getClientId())
                                .username(session.getUsername())
                                .build())
                        .subscribeOn(contextHolder().getDispatchScheduler())
                        .subscribe());
                if (tcpConnection != null && !tcpConnection.isDisposed()) {
                    tcpConnection.dispose();
                }
                break;
```

补 import：

```java
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;
```

- [x] **Step 2: 运行网络测试**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test`
Expected: `normalDisconnectDoesNotPublishWill` / `disconnectWithWillReasonPublishesWill` 通过。

- [x] **Step 3: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java
git commit -m "feat(v5): DISCONNECT 解析原因码与 Session Expiry，按正常/异常断开处理 Will"
```

---

## Task 12: Bootstrap shutdown 与示例配置

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/Bootstrap.java`
- Modify: `jmqx-example/jmqx-spring-boot/src/main/java/plus/jmqx/example/broker/config/MqttBrokerConfigurationFactory.java`

- [x] **Step 1: Bootstrap.shutdown 关闭上下文**

把 `shutdown()` 替换为：

```java
    /**
     * 关闭服务
     */
    public void shutdown() {
        transports.forEach(Transport::dispose);
        ReceiveContext<?> context = NamespaceContextHolder.get(
                config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode()).getContext();
        if (context != null) {
            context.shutdown();
        }
    }
```

补 import：

```java
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
```

- [x] **Step 2: 示例配置工厂增加映射**

在 `MqttBrokerConfigurationFactory` 字段区追加：

```java
    @Value(value = "${jmqx.tcp.session-expiry-sweep-millis:1000}")
    private Long sessionExpirySweepIntervalMillis;

    @Value(value = "${jmqx.tcp.max-expiry-tasks-per-tick:10000}")
    private Integer maxExpiryTasksPerTick;

    @Value(value = "${jmqx.tcp.max-session-expiry-interval:0}")
    private Long maxSessionExpiryInterval;

    @Value(value = "${jmqx.tcp.v3-session-expiry-seconds:0}")
    private Long v3SessionExpirySeconds;

    @Value(value = "${jmqx.tcp.assigned-client-id-prefix:jmqx-}")
    private String assignedClientIdPrefix;
```

在 `createInstance()` 末尾追加：

```java
        config.setSessionExpirySweepIntervalMillis(sessionExpirySweepIntervalMillis);
        config.setMaxExpiryTasksPerTick(maxExpiryTasksPerTick);
        config.setMaxSessionExpiryInterval(maxSessionExpiryInterval);
        config.setV3SessionExpirySeconds(v3SessionExpirySeconds);
        config.setAssignedClientIdPrefix(assignedClientIdPrefix);
```

- [x] **Step 3: 编译验证**

Run: `mvn -pl jmqx-broker,jmqx-example/jmqx-spring-boot -DskipTests compile`
Expected: `BUILD SUCCESS`。

- [x] **Step 4: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/Bootstrap.java \
        jmqx-example/jmqx-spring-boot/src/main/java/plus/jmqx/example/broker/config/MqttBrokerConfigurationFactory.java
git commit -m "feat(v5): Bootstrap 关闭会话调度器并补充示例配置映射"
```

---

## Task 13: 全量回归与网络测试修正

> **Task 10 质量复审遗留（非阻塞，回归阶段评估）**
> 1. `ConnectProcessor.sendOfflineMessage` 的“registry 身份检查 + 逐条回填”非原子：cleanStart 接管与回填并发时，
>    尾部消息可能在新会话队列中滞留。修复方向：整段回填放进 `sessionMessages.compute(clientId, ...)`，
>    或在 destroy 清理与回填外层统一使用 `synchronized(session)`。
> 2. 回填前 `isCurrent` 检查通过、`connection.write` 时被 takeover，write 静默 no-op 但循环前进，恢复式接管下会丢单条；
>    可让 write 返回是否写入，未写入时从当前索引回填。
> 3. `placeholder.disposableClose()` 作用于共享会话，极端 takeover 时序下可能取消后继连接的 pre-auth 关闭定时器；
>    建议改为对来源 connection 作用。
> 4. `incrementConnectionsSafely` 失败被吞而递减仍执行，自定义 MetricsManager 异常时计数可能为 -1。
> 5. `dispatchConnectionLost` 在读迟到续作时使用共享会话当时的 clientId/username，事件元数据可能属于新会话。
> 6. Probe6/Probe7（迟到 CONNECT 续作不得作用于后继连接）目前只有 `sourceConnection` 单测，缺 raw-socket 集成回归。
> 7. `CommonProcessor` DISCONNECT 的 `session.getConnection()` 捕获可能已指向 takeover 后的新连接；应优先使用
>    `wrapper.getConnection()` 来源连接（与 Task 10 source 方案一致），仅在为空时回退。
> 8. DISCONNECT 写入后客户端立即关闭 TCP 与异步 control 线程处理存在排序竞态：`onDispose → detach(NETWORK_CLOSED)`
>    可能先于 DISCONNECT 处理，导致 0x00 仍按异常断开发布 Will。修复需要把终端 detach 串行化到控制通道，或对
>    `NETWORK_CLOSED` 的 Will 发布做可证明安全的延迟；独立任务评估，勿用测试 sleep 掩盖。
> 9. Task 12 质量复审记录：`ReceiveContext.shutdown()` 目前只 dispose `ExpiryQueue`，`jmqx-dispatch` / `jmqx-cluster`
>    boundedElastic、`MqttReceiveContext.loopResources`、`TimeAckManager`、traffic shaping handler 与 `MqttTransport`
>    注册的 JVM shutdown hook 均未释放；同 JVM 反复建/停会累积线程与 hook。单列跟进，不在 Task 12 范围。
> 10. 最终审查记录：集群 Close 广播位于二次 `isCurrent` 检查之后、CONNACK 之前；source 在广播与 CONNACK 之间被
>     takeover/TCP 失败时，远端旧会话可能已被销毁而新连接未收到 CONNACK。彻底修复需在 `CloseMqttMessage` 携带
>     origin/generation 或增加 CONNACK 成功屏障；当前窗口极窄，作为已知残余。
> 11. `ConnectProcessor` 的 Close 广播当前未按 `clusterConfig.isEnabled()` 与 `source.isCurrent(session)` 守卫，
>    集群关闭时也会产生一次空调度；建议后续补守卫与 ConnectProcessor 层回归测试。
> 12. `reconnectAfterExpiryPublishesDueWillAndDestroys` 单测只断言 Will 清理，无法证明 `publishDueWill` 被调用；
>    真实发布由 `willDeadlineElapsedBeforeReconnectStillPublishes` 网络用例覆盖。建议改名或改为真实发布捕获。
>
> **关闭状态（2026-12-03）**：1/2 → `1109774`；3/10/11/12 → `ed5f9b3`；4/5 → `e63d94c`；6 → `6e962cd`；8 → `8571ec5`；9 → `946a898`。
> 其中遗留 10 仅改善为 CONNACK 先入队、Close 广播后置并加启用/当前连接守卫，仍缺 flush 屏障；其余残余见设计 §11.1。

**Files:**
- Modify as needed: `ConnectProcessor` / `SessionManager` / `MqttSession` / `MqttConnection`

- [x] **Step 1: 运行 broker 全量单元测试**

Run: `mvn -pl jmqx-broker test`
Expected: `BUILD SUCCESS`。若失败，先修代码，不改测试断言。

- [x] **Step 2: 运行网络协议测试**

Run: `mvn -pl jmqx-broker -Dtest=MqttNetworkProtocolTest,Mqtt5SessionLifecycleTest -Djmqx.network.tests=true test`
Expected: 全部通过。

- [x] **Step 3: 运行客户端集成测试**

Run: `mvn -pl jmqx-client -Dtest='Mqtt3ClientIT,Mqtt5ClientIT,Mqtt3TransportIT,Mqtt5TransportIT' test`
Expected: 全部通过。

- [x] **Step 4: 运行集群集成测试（可选，环境允许时）**

Run: `mvn -pl jmqx-cluster -Djmqx.integration.tests=true test`
Expected: 全部通过。若本机无法绑定多端口/回环网络，记录后跳过。

- [x] **Step 5: 提交修正（如有）**

```bash
git add jmqx-broker/src jmqx-client/src jmqx-example
git commit -m "fix(v5): 修正会话生命周期网络测试暴露的问题"
```

> 若 Step 1-4 一次通过，跳过本提交。

---

## Task 14: 文档更新

**Files:**
- Modify: `jmqx-broker/README.md`
- Modify: `README.md`

- [x] **Step 1: 更新 broker README v5 表**

把表格中以下行状态改为 ✅，并更新说明：

- `Clean Start / 会话持久化`：按 Clean Start 位丢弃/恢复会话；Session Expiry 默认 0
- `CONNACK sessionPresent`：按 Clean Start / cleanSession 正确设置
- `Session Expiry Interval`：支持 CONNECT/DISCONNECT；`maxSessionExpiryInterval` 可截断
- `Will Delay / Will Properties`：支持延迟发布与 v5 Will Properties
- `Assigned Client Identifier`：空 clientId 按协议分配并回传

在表格下方补充限制：

```markdown
> 会话状态仅存内存；QoS1/QoS2 飞行态跨重连不恢复（断连即清理）；集群节点间不共享会话。
```

- [x] **Step 2: 更新 broker README 配置表**

在“连接行为与容量”表追加：

```markdown
| `sessionExpirySweepIntervalMillis` | 会话过期/Will Delay 扫描周期（毫秒） | `1000` |
| `maxExpiryTasksPerTick` | 单次扫描最多处理任务数 | `10000` |
| `maxSessionExpiryInterval` | v5 会话过期上限（秒），0=不限制 | `0` |
| `v3SessionExpirySeconds` | v3 持久会话过期（秒），0=永不过期 | `0` |
| `assignedClientIdPrefix` | 服务端分配 clientId 前缀 | `jmqx-` |
```

- [x] **Step 3: 更新根 README changelog**

在“改进点”列表末尾追加：

```markdown
30. 增强：MQTT 5 会话生命周期首期——Clean Start 语义修正、Session Expiry、CONNACK sessionPresent、Will Delay/Properties、Assigned Client Identifier；会话与网络连接解耦（2026-12-2）（1.4.23-SNAPSHOT）
```

- [x] **Step 4: 提交**

```bash
git add jmqx-broker/README.md README.md
git commit -m "docs(v5): 更新会话生命周期特性表、配置与 changelog"
```

---

## Self-Review

**1. Spec coverage**

| Spec 要求 | 覆盖 Task |
|-----------|-----------|
| 配置（5 项） | Task 1 |
| `SessionStatus.DESTROYED` | Task 1 |
| 指标 default 方法 | Task 1 |
| v5 Property 读取 | Task 2 |
| Will Delay / Properties 模型 | Task 2 |
| CONNACK `sessionPresent` / Assigned ID / 截断 expiry | Task 3 |
| 分桶过期队列、限批、取消 | Task 4 |
| `MqttConnection` 与 `MqttSession` 解耦 | Task 5 |
| 旧连接 `onDispose` 防护 | Task 5 |
| v3 属性隔离（spec §7.2 补充） | Task 6 |
| `SessionManager` connect/disconnect/detach/destroy | Task 7 |
| Clean Start 销毁、恢复、接管 | Task 7 |
| 空 clientId 规则 | Task 7 |
| 上下文/传输接入 | Task 8 |
| 网络测试（12 个场景，含注册中心无残留） | Task 9 |
| 集群 CloseMqttMessage 走 SessionManager.destroy | Task 8 |
| CONNECT 流程接入 | Task 10 |
| DISCONNECT 原因码/Session Expiry | Task 11 |
| Bootstrap shutdown | Task 12 |
| 示例配置 | Task 12 |
| README/changelog | Task 14 |

**2. Placeholder scan**

本计划没有 `TBD` / `TODO` / “适当处理错误”等占位；所有新增类、关键方法、测试与命令均已给出。

**3. Type consistency**

- `MqttConnection.init(Connection, TimeAckManager)` → `MqttSession.placeholder(...)`
- `MqttSession.attach(MqttConnection)` / `getMqttConnection()` / `getGeneration()`
- `SessionManager.connect(MqttConnection, ConnectRequest)` → `ConnectResult`
- `ConnectResult(session, sessionPresent, assignedClientId, sessionExpiryInterval)`
- `ExpiryQueue.schedule(String, TaskType, long, Runnable)` / `cancel(String, TaskType)` / `sweepOnce(long)`
- `MqttPropertiesUtils.getInt/getUnsignedInt/getString/getBinary/getByte/getUserProperties`
- `MqttMessageBuilder.connectAckMessage(code, version, sessionPresent, extraProperties)`
- `MessageUtils.wrapPublishMessage(message, qos, messageId, protocolVersion)`

**4. 执行顺序提醒**

- Task 9 的网络测试在 Task 10/11 完成前会失败，这是预期的红-绿基线。
- 若 `MqttSession.generateId` 在纯状态单测中被调用会 NPE；单测不要调用它。
- `DefaultSessionManagerTest` 使用 `new MqttConnection(null, null)`，只验证状态转换，不验证网络写。
- `RawMqttClient` 的 `WillSpec` 只覆盖测试所需的 Will Delay/Content Type/User Property；如需更多属性，按同样模式扩展。
