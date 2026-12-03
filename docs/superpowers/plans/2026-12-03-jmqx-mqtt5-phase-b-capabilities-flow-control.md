# MQTT v5 Phase B：能力协商与流控 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 `jmqx-broker` 中落地 MQTT 5 能力协商、双向 Receive Maximum、双向 Topic Alias、Maximum Packet Size、Maximum QoS 与 Server Keep Alive，并保持 v3 行为不变。

**Architecture:** 服务端能力由 `MqttConfiguration` 派生成 `ServerCapabilities`；连接级状态（协商上限、双向别名、入站配额）放在 `MqttConnection`，会话级状态（出站配额、待发队列）放在 `MqttSession`。处理器只做编排，PUBLISH 统一经 `MqttSession.sendPublish` / `MqttConnection.sendPublish` 出口。

**Tech Stack:** Java 17、Netty 4.1.119 (`netty-codec-mqtt`)、Reactor Netty、JUnit 5、Maven。

**Spec:** `docs/superpowers/specs/2026-12-03-jmqx-mqtt5-phase-b-capabilities-flow-control-design.md`

---

## 文件结构

**新增：**

- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ServerCapabilities.java`
  - 服务端能力的唯一派生入口：配置归一化 + CONNACK 属性。
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/PublishResult.java`
  - 出站 PUBLISH 的四种结果与所有权契约。
- `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MqttPacketSize.java`
  - 与 Netty 编码一致的 PUBLISH/CONNACK 编码后大小计算。
- 测试：
  - `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ServerCapabilitiesTest.java`
  - `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionFlowControlTest.java`
  - `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttSessionFlowControlTest.java`
  - `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/TopicAliasTest.java`
  - `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MqttPacketSizeTest.java`
  - `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5CapabilityFlowControlTest.java`

**修改：**

- `MqttConfiguration.java`：新增 5 个配置字段。
- `MqttMessageBuilder.java`：CONNACK 能力属性重载。
- `ConnectProcessor.java`：客户端属性解析/校验、Keep Alive 覆盖、能力下发、出站/入站流控配置、离线回放。
- `MqttConnection.java`：协商结果、入站配额、双向别名、`sendPublish`、包大小检查、协议错误关闭。
- `MqttSession.java`：出站配额、待发队列、ACK 释放/排空、detach/takeover/destroy 清理、PUBLISH 路由。
- `MqttReceiveContext.java`：解码失败（超大/畸形）处理、入站 Topic Alias 解析。
- `PublishProcessor.java`：入站顺序（别名、QoS 上限、配额）、QoS2 重复包、ACK 后释放。
- `PublishAckProcessor.java` / `CommonProcessor.java`：出站配额与别名释放、失败 PUBREC 语义、入站 QoS2 释放。
- `SubscribeProcessor.java`：SUBACK 降级与 retained 下发 QoS。
- `DefaultSessionManager.java`：detach 转离线队列、takeover 保留 pending、destroy 清理。
- 测试：`MqttMessageBuilderTest`、`MqttReceiveContextTest`、`DefaultSessionManagerTest`、`ConnectProcessorTest`、`RawMqttClient`。

---

## B1 能力协商

### Task 1: 配置字段与 `ServerCapabilities`

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java`（`messageMaxSize` 字段之后）
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ServerCapabilities.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ServerCapabilitiesTest.java`

- [ ] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttProperties;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.MAXIMUM_QOS;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RETAIN_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServerCapabilitiesTest {

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        return ((MqttProperties.IntegerProperty) properties.getProperty(type.value())).value();
    }

    @Test
    void defaultsMatchBrokerConfiguration() {
        ServerCapabilities capabilities = ServerCapabilities.from(new MqttConfiguration());

        assertEquals(4194304, capabilities.maximumPacketSize());
        assertEquals(65535, capabilities.receiveMaximum());
        assertEquals(2, capabilities.maximumQos());
        assertEquals(16, capabilities.topicAliasMaximum());
        assertNull(capabilities.serverKeepAliveSeconds());
        assertTrue(capabilities.retainAvailable());
        assertFalse(capabilities.sharedSubscriptionAvailable());
    }

    @Test
    void invalidConfigurationValuesAreNormalized() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMessageMaxSize(0);
        config.setReceiveMaximum(0);
        config.setMaximumQos(3);
        config.setTopicAliasMaximum(-1);
        config.setServerKeepAliveSeconds(-5L);

        ServerCapabilities capabilities = ServerCapabilities.from(config);

        assertEquals(4194304, capabilities.maximumPacketSize());
        assertEquals(65535, capabilities.receiveMaximum());
        assertEquals(2, capabilities.maximumQos());
        assertEquals(16, capabilities.topicAliasMaximum());
        assertNull(capabilities.serverKeepAliveSeconds());
    }

    @Test
    void connackPropertiesContainAllConfiguredCapabilities() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMessageMaxSize(1024);
        config.setReceiveMaximum(10);
        config.setMaximumQos(1);
        config.setTopicAliasMaximum(4);
        config.setServerKeepAliveSeconds(30L);

        MqttProperties properties = ServerCapabilities.from(config).toConnackProperties();

        assertEquals(1, intProperty(properties, MAXIMUM_QOS));
        assertEquals(1024, intProperty(properties, MAXIMUM_PACKET_SIZE));
        assertEquals(10, intProperty(properties, RECEIVE_MAXIMUM));
        assertEquals(4, intProperty(properties, TOPIC_ALIAS_MAXIMUM));
        assertEquals(30, intProperty(properties, SERVER_KEEP_ALIVE));
        assertEquals(1, intProperty(properties, RETAIN_AVAILABLE));
        assertEquals(0, intProperty(properties, SHARED_SUBSCRIPTION_AVAILABLE));
    }

    @Test
    void serverKeepAliveIsOmittedWhenNotConfigured() {
        MqttProperties properties = ServerCapabilities.defaults().toConnackProperties();

        assertNull(properties.getProperty(SERVER_KEEP_ALIVE.value()));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ServerCapabilitiesTest test`
Expected: 编译失败，提示 `ServerCapabilities` / `setReceiveMaximum` 不存在。

- [ ] **Step 3: 新增配置字段**

在 `MqttConfiguration.java` 的 `messageMaxSize` 字段（约第 94 行）之后插入：

```java
    /**
     * 服务端入站 Receive Maximum（1..65535；0 归一化为 65535）
     */
    private Integer             receiveMaximum        = 65535;
    /**
     * 服务端支持的最大 QoS（0/1/2；越界归一化为 2）
     */
    private Integer             maximumQos            = 2;
    /**
     * 服务端 Topic Alias 上限（入站与出站分配上限，0..65535）
     */
    private Integer             topicAliasMaximum     = 16;
    /**
     * 服务端覆盖 Keep Alive（秒）：null=不覆盖，0=禁用，>0=覆盖值
     */
    private Long                serverKeepAliveSeconds;
    /**
     * 每会话出站待发队列上限，0=不限制
     */
    private Integer             maxPendingMessages    = 10000;
```

- [ ] **Step 4: 实现 `ServerCapabilities`**

```java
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
        // MQTT 5：Maximum QoS 只能为 0/1；值为 2 表示不限制，必须省略
        if (maximumQos < 2) {
            properties.add(integer(MqttProperties.MqttPropertyType.MAXIMUM_QOS, maximumQos));
        }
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
```

- [ ] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=ServerCapabilitiesTest test`
Expected: `Tests run: 4, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/ServerCapabilities.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/ServerCapabilitiesTest.java
git commit -m "feat(v5): 新增服务端能力配置与 CONNACK 能力属性"
```

---

### Task 2: CONNACK 能力属性重载

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java:255-318`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java`

- [ ] **Step 1: 写失败测试**

在 `MqttMessageBuilderTest` 中追加：

```java
    @Test
    void v5ConnAckAdvertisesConfiguredCapabilities() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMaximumQos(1);
        config.setReceiveMaximum(10);
        config.setTopicAliasMaximum(4);
        config.setServerKeepAliveSeconds(30L);

        MqttProperties extra = new MqttProperties();
        extra.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value(), "jmqx-caps"));

        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, extra, ServerCapabilities.from(config));

        MqttProperties properties = ack.variableHeader().properties();
        assertEquals(1, intProperty(properties, MqttProperties.MqttPropertyType.MAXIMUM_QOS));
        assertEquals(10, intProperty(properties, MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM));
        assertEquals(4, intProperty(properties, MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM));
        assertEquals(30, intProperty(properties, MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE));
        assertEquals("jmqx-caps", ((MqttProperties.StringProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value())).value());
    }

    @Test
    void rejectedV5ConnAckDoesNotAdvertiseCapabilities() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                MqttVersion.MQTT_5.protocolLevel(), false, null, null);

        assertTrue(ack.variableHeader().properties().listAll().isEmpty());
    }

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        return ((MqttProperties.IntegerProperty) properties.getProperty(type.value())).value();
    }
```

补充 import：

```java
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttMessageBuilderTest test`
Expected: 编译失败，提示 `connectAckMessage` 五参数重载不存在。

- [ ] **Step 3: 修改 `connectAckMessage`**

把现有四参数方法替换为以下两个方法（保留既有行为）：

```java
    /**
     * 创建 CONNACK 消息（带 sessionPresent 与附加属性，使用默认能力）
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
        return connectAckMessage(connectReturnCode, version, sessionPresent, extraProperties,
                ServerCapabilities.defaults());
    }

    /**
     * 创建 CONNACK 消息（带能力集）
     * <p>
     * {@code capabilities == null} 表示拒绝路径：v5 只写附加属性，不宣告服务端能力。
     *
     * @param connectReturnCode 连接返回码
     * @param version           MQTT 协议版本
     * @param sessionPresent    是否复用了已有会话
     * @param extraProperties   附加属性（v5）；v3 忽略
     * @param capabilities      服务端能力（可空）
     * @return CONNACK 消息
     */
    public static MqttConnAckMessage connectAckMessage(MqttConnectReturnCode connectReturnCode, byte version,
                                                       boolean sessionPresent,
                                                       MqttProperties extraProperties,
                                                       ServerCapabilities capabilities) {
        MqttProperties properties = MqttProperties.NO_PROPERTIES;
        if (MqttVersion.MQTT_5.protocolLevel() == version) {
            properties = capabilities == null ? new MqttProperties() : capabilities.toConnackProperties();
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

并在文件顶部 import：

```java
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
```

- [ ] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttMessageBuilderTest test`
Expected: `Tests run: 5, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java
git commit -m "feat(v5): CONNACK 输出服务端能力集"
```

---

### Task 3: CONNECT 客户端属性、Keep Alive 与流控配置

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`（新增 `configureFlowControl` 与字段）
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionStateTest.java`

- [ ] **Step 1: 写失败测试**

在 `ConnectProcessorTest` 中追加：

```java
    @Test
    void parseClientPropertiesUsesDefaultsWhenAbsent() {
        ConnectProcessor.ClientProperties properties =
                ConnectProcessor.ClientProperties.parse(connectHeader(60, MqttProperties.NO_PROPERTIES));

        assertNotNull(properties);
        assertEquals(0, properties.maximumPacketSize());
        assertEquals(65535, properties.receiveMaximum());
        assertEquals(0, properties.topicAliasMaximum());
    }

    @Test
    void parseClientPropertiesReadsAllV5Values() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value(), 1024));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM.value(), 10));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM.value(), 4));

        ConnectProcessor.ClientProperties parsed =
                ConnectProcessor.ClientProperties.parse(connectHeader(60, properties));

        assertNotNull(parsed);
        assertEquals(1024, parsed.maximumPacketSize());
        assertEquals(10, parsed.receiveMaximum());
        assertEquals(4, parsed.topicAliasMaximum());
    }

    @Test
    void parseClientPropertiesRejectsZeroReceiveMaximumAndZeroPacketSize() {
        MqttProperties receive = new MqttProperties();
        receive.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM.value(), 0));
        assertNull(ConnectProcessor.ClientProperties.parse(connectHeader(60, receive)));

        MqttProperties packet = new MqttProperties();
        packet.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value(), 0));
        assertNull(ConnectProcessor.ClientProperties.parse(connectHeader(60, packet)));
    }

    @Test
    void effectiveKeepAliveUsesServerOverrideOnlyWhenConfigured() {
        MqttConfiguration config = new MqttConfiguration();
        MqttConnectVariableHeader header = connectHeader(60, MqttProperties.NO_PROPERTIES);
        assertEquals(60L, ConnectProcessor.effectiveKeepAlive(config, header));

        config.setServerKeepAliveSeconds(15L);
        assertEquals(15L, ConnectProcessor.effectiveKeepAlive(config, header));
    }

    @Test
    void flowControlConfigurationAppliesNegotiatedLimits() {
        MqttConnection connection = MqttConnection.init(null, null);
        ServerCapabilities capabilities = new ServerCapabilities(
                1024, 7, 1, 3, 30L, true, false);

        connection.configureFlowControl(capabilities, 512, 9, 2);

        assertEquals(1, connection.getMaximumQos());
        assertEquals(7, connection.getInboundReceiveMaximum());
        assertEquals(3, connection.getInboundTopicAliasLimit());
        assertEquals(2, connection.getOutboundTopicAliasLimit());
        assertEquals(512, connection.getClientMaximumPacketSize());
        assertEquals(9, connection.getClientReceiveMaximum());
    }

    private static MqttConnectVariableHeader connectHeader(int keepAlive, MqttProperties properties) {
        return new MqttConnectVariableHeader("MQTT", MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, keepAlive, properties);
    }
```

补充 import：

```java
import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttProperties;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorTest test`
Expected: 编译失败，提示 `ClientProperties` / `effectiveKeepAlive` / `configureFlowControl` 不存在。

- [ ] **Step 3: 给 `MqttConnection` 增加协商字段与配置入口**

在 `MqttConnection` 字段区（`connectReserved` 之后）加入：

```java
    private volatile int clientMaximumPacketSize;
    private volatile int clientReceiveMaximum = ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM;
    private volatile int inboundReceiveMaximum = ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM;
    private volatile int inboundTopicAliasLimit;
    private volatile int outboundTopicAliasLimit;
    private volatile int maximumQos = ServerCapabilities.DEFAULT_MAXIMUM_QOS;
```

在 `tryReserveConnect()` 之后加入：

```java
    /**
     * 应用本次 CONNECT 协商结果
     *
     * @param capabilities             服务端能力
     * @param clientMaximumPacketSize  客户端 Maximum Packet Size（0=未声明）
     * @param clientReceiveMaximum     客户端 Receive Maximum
     * @param clientTopicAliasMaximum  客户端 Topic Alias Maximum
     */
    public void configureFlowControl(ServerCapabilities capabilities, int clientMaximumPacketSize,
                                     int clientReceiveMaximum, int clientTopicAliasMaximum) {
        ServerCapabilities caps = capabilities == null ? ServerCapabilities.defaults() : capabilities;
        this.maximumQos = caps.maximumQos();
        this.inboundReceiveMaximum = caps.receiveMaximum();
        this.inboundTopicAliasLimit = caps.topicAliasMaximum();
        this.clientMaximumPacketSize = Math.max(0, clientMaximumPacketSize);
        this.clientReceiveMaximum = clientReceiveMaximum < 1
                ? ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM
                : Math.min(clientReceiveMaximum, ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM);
        this.outboundTopicAliasLimit = Math.min(Math.max(0, clientTopicAliasMaximum), caps.topicAliasMaximum());
    }
```

并在文件顶部 import：

```java
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
```

- [ ] **Step 4: 在 `ConnectProcessor` 中解析、校验与生效**

在 `ConnectProcessor` 的 `rejectionCode` 方法之前加入：

```java
    /**
     * CONNECT 客户端声明的流控属性
     */
    record ClientProperties(int maximumPacketSize, int receiveMaximum, int topicAliasMaximum) {

        static final ClientProperties DEFAULT = new ClientProperties(0,
                ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM, 0);

        /**
         * 解析并校验 v5 CONNECT 属性
         *
         * @param header CONNECT 可变头
         * @return 属性；Receive Maximum=0 或 Maximum Packet Size=0 返回 null
         */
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
            Long topicAliasMaximum = MqttPropertiesUtils.getUnsignedInt(properties,
                    MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM);
            int maxPacket = maximumPacketSize == null ? 0
                    : (int) Math.min(maximumPacketSize, Integer.MAX_VALUE);
            int receive = receiveMaximum == null ? ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM
                    : (int) Math.min(receiveMaximum, ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM);
            int alias = topicAliasMaximum == null ? 0
                    : (int) Math.min(topicAliasMaximum, ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM);
            return new ClientProperties(maxPacket, receive, alias);
        }
    }

    /**
     * 计算有效 Keep Alive：服务端配置覆盖优先
     *
     * @param config MQTT 配置
     * @param header CONNECT 可变头
     * @return 有效 Keep Alive（秒）
     */
    static long effectiveKeepAlive(MqttConfiguration config, MqttConnectVariableHeader header) {
        ServerCapabilities capabilities = ServerCapabilities.from(config);
        return capabilities.serverKeepAliveSeconds() != null
                ? capabilities.serverKeepAliveSeconds() : header.keepAliveTimeSeconds();
    }

    /**
     * 出站待发队列上限
     *
     * @param config MQTT 配置
     * @return 上限，0=不限制
     */
    static int maxPendingMessages(MqttConfiguration config) {
        Integer value = config.getMaxPendingMessages();
        return value == null ? 10000 : value;
    }
```

在 `process` 的版本校验之后（`MqttVersion version = ...` 之前）加入：

```java
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                && ClientProperties.parse(header) == null) {
            MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
            rejected(source, session, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR);
            return;
        }
```

在 `doAfterAuthenticated` 的 `if (source == null || !source.active())` 返回之后加入：

```java
        ServerCapabilities capabilities = ServerCapabilities.from(context.getConfiguration());
        ClientProperties clientProperties = mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                ? ClientProperties.parse(header) : ClientProperties.DEFAULT;
        if (clientProperties == null) {
            rejected(source, placeholder, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR);
            return;
        }
        source.configureFlowControl(capabilities, clientProperties.maximumPacketSize(),
                clientProperties.receiveMaximum(), clientProperties.topicAliasMaximum());
```

把 `ConnectRequest` 的 `header.keepAliveTimeSeconds()` 替换为：

```java
        long effectiveKeepAlive = effectiveKeepAlive(context.getConfiguration(), header);
        ConnectRequest request = new ConnectRequest(clientId, assignedClientId, username, mqttVersion,
                effectiveKeepAlive, header.isCleanSession(), requestedExpiry, will);
```

把 `onReadIdle` 改为使用有效 Keep Alive：

```java
        long idleTimeout = session.getKeepalive() * MILLI_SECOND_PERIOD << 1;
```

把 `ok` 的签名改为：

```java
    private void ok(MqttSession session, MqttConnection connection, MqttReceiveContext context,
                    byte mqttVersion, ConnectResult result, ServerCapabilities capabilities) {
```

并把内部的 `MqttMessageBuilder.connectAckMessage(..., extra)` 改为：

```java
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, mqttVersion, sessionPresent, extra, capabilities);
```

把 `ok` 的调用改为：

```java
        ok(session, source, context, mqttVersion, result, capabilities);
```

把 `rejected` 的 CONNACK 构建改为：

```java
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(code, mqttVersion, false, null, null);
```

在 `ConnectProcessor` 顶部 import：

```java
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
```

- [ ] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorTest,MqttConnectionStateTest test`
Expected: `Tests run: 24, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionStateTest.java
git commit -m "feat(v5): 解析 CONNECT 能力属性并应用 Keep Alive 覆盖"
```

---

### Task 4: Maximum QoS、SUBACK 降级与离线下发 QoS

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`（离线缓存 QoS）
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessorTest.java`（新建）

- [ ] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.message.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SubscribeProcessorTest {

    @Test
    void grantedQosIsCappedByServerMaximum() {
        assertEquals(1, SubscribeProcessor.grantedQos(2, 1));
        assertEquals(0, SubscribeProcessor.grantedQos(1, 0));
        assertEquals(2, SubscribeProcessor.grantedQos(2, 2));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=SubscribeProcessorTest test`
Expected: 编译失败，提示 `grantedQos` 不存在。

- [ ] **Step 3: 修改 `SubscribeProcessor`**

在类中加入：

```java
    /**
     * 计算 SUBACK 授予 QoS
     *
     * @param requested    请求 QoS
     * @param maximumQos   服务端上限
     * @return 授予 QoS
     */
    static int grantedQos(int requested, int maximumQos) {
        return Math.min(requested, maximumQos);
    }
```

在 `process` 中、`context.getAclExecutor().supply(...)` 之前计算：

```java
        MqttConfiguration mqttConfiguration = context.getConfiguration() instanceof MqttConfiguration cfg
                ? cfg : new MqttConfiguration();
        int maximumQos = ServerCapabilities.from(mqttConfiguration).maximumQos();
```

把 `evaluateSubscriptions(...)` 调用改为：

```java
                () -> evaluateSubscriptions(aclManager, session, subscriptions, subscriptionLimit,
                        existingTopicCount, denyReasonCode, maximumQos),
```

把方法签名改为：

```java
    private SubscribeAclResult evaluateSubscriptions(AclManager aclManager,
                                                     MqttSession session,
                                                     List<MqttTopicSubscription> subscriptions,
                                                     int subscriptionLimit,
                                                     int existingTopicCount,
                                                     int denyReasonCode,
                                                     int maximumQos) {
```

把循环中的 `SubscribeTopic` 与 reason code 改为：

```java
            int granted = grantedQos(subscription.qualityOfService().value(), maximumQos);
            SubscribeTopic topic = new SubscribeTopic(subscription.topicFilter(), MqttQoS.valueOf(granted), session);
            if (aclManager.check(session, topic.getTopicFilter(), AclAction.SUBSCRIBE)) {
                topics.add(topic);
                addedCount++;
                reasonCodes.add(granted);
            } else {
                reasonCodes.add(denyReasonCode);
            }
```

把 `applySubscribeResult` 中的 retained 判定改为：

```java
            for (int i = 0; i < subscriptions.size(); i++) {
                if (i < result.reasonCodes().size() && result.reasonCodes().get(i) <= 2) {
                    loadRetainMessage(messageRegistry, session, subscriptions.get(i),
                            MqttQoS.valueOf(result.reasonCodes().get(i)));
                }
            }
```

把 `loadRetainMessage` 改为：

```java
    private void loadRetainMessage(MessageRegistry messageRegistry, MqttSession session,
                                   MqttTopicSubscription subscription, MqttQoS grantedQos) {
        String topic = subscription.topicFilter();
        messageRegistry.getRetainMessage(topic).forEach(msg ->
                session.write(msg.toPublishMessage(session, grantedQos.value()), false));
    }
```

顶部 import：

```java
import io.netty.handler.codec.mqtt.MqttQoS;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
```

- [ ] **Step 4: 修改离线缓存 QoS（`PublishProcessor`）**

把 `send(Set<SubscribeTopic>, ...)` 与 `filterOfflineSession` 替换为：

```java
    private void send(Set<SubscribeTopic> subscribeTopics, MqttPublishMessage message, MessageRegistry messageRegistry) {
        subscribeTopics.stream()
                .filter(t1 -> filterOfflineSession(t1, messageRegistry, message))
                .forEach(t2 -> {
                    int packetId = t2.getSession().generateMessageId();
                    if (packetId < 0) {
                        log.warn("skip publish to [{}]: no available packet ID", t2.getSession().getClientId());
                        return;
                    }
                    MqttPublishMessage pmsg = MessageUtils.wrapPublishMessage(
                            message, t2.getQoS(), packetId, t2.getSession().getProtocolVersion());
                    t2.getSession().write(pmsg, t2.getQoS().value() > 0);
                });
    }

    /**
     * 离线会话按实际下发 QoS 缓存消息并跳过发送
     *
     * @param topic           订阅
     * @param messageRegistry 消息注册中心
     * @param message         发布消息
     * @return 是否可发送
     */
    private boolean filterOfflineSession(SubscribeTopic topic, MessageRegistry messageRegistry,
                                         MqttPublishMessage message) {
        MqttSession session = topic.getSession();
        if (session.getStatus() == SessionStatus.ONLINE) {
            return true;
        }
        MqttPublishMessage delivery = MessageUtils.wrapPublishMessage(
                message, topic.getQoS(), 0, session.getProtocolVersion());
        messageRegistry.saveSessionMessage(SessionMessage.of(session.getClientId(), delivery));
        MessageUtils.safeRelease(delivery);
        return false;
    }
```

- [ ] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=SubscribeProcessorTest,MqttMessageBuilderTest test`
Expected: `Tests run: 6, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/SubscribeProcessorTest.java
git commit -m "feat(v5): SUBACK 按服务端 Maximum QoS 降级"
```

---

## B2 Receive Maximum

### Task 5: 连接级入站配额

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionFlowControlTest.java`（新建）

- [ ] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.channel;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttConnectionFlowControlTest {

    @Test
    void inboundQuotaIsExclusiveAndReleasedByPacketId() {
        MqttConnection connection = MqttConnection.init(null, null);

        assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(2, 1));
        assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(2, 2));
        assertEquals(MqttConnection.InboundQuota.EXCEEDED, connection.tryAcquireInbound(2, 3));

        connection.releaseInbound(1);
        assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(2, 3));
        assertEquals(MqttConnection.InboundQuota.EXCEEDED, connection.tryAcquireInbound(2, 4));
    }

    @Test
    void duplicateOrUnknownReleaseIsNoOp() {
        MqttConnection connection = MqttConnection.init(null, null);
        assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(1, 7));

        connection.releaseInbound(7);
        connection.releaseInbound(7);
        connection.releaseInbound(99);

        // 只释放了一次，仍可再获取一个名额
        assertEquals(MqttConnection.InboundQuota.ACQUIRED, connection.tryAcquireInbound(1, 8));
        assertEquals(MqttConnection.InboundQuota.EXCEEDED, connection.tryAcquireInbound(1, 9));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttConnectionFlowControlTest test`
Expected: 编译失败，提示 `tryAcquireInbound` / `releaseInbound` 不存在。

- [ ] **Step 3: 实现配额**

在 `MqttConnection` 字段区加入：

```java
    @Getter(AccessLevel.NONE)
    private final java.util.concurrent.atomic.AtomicInteger inboundInflight =
            new java.util.concurrent.atomic.AtomicInteger();
    @Getter(AccessLevel.NONE)
    private final java.util.Set<Integer> inboundQuotaPacketIds =
            java.util.concurrent.ConcurrentHashMap.newKeySet();
```

在 `configureFlowControl` 之后加入：

```java
    /**
     * 入站配额获取结果
     */
    public enum InboundQuota {
        /** 成功占用一个新名额 */
        ACQUIRED,
        /** packetId 已持有名额，属于重复报文，不重复计数 */
        DUPLICATE,
        /** 达到 Receive Maximum 上限 */
        EXCEEDED
    }

    /**
     * 尝试占用一个入站 QoS1/2 配额
     *
     * @param packetId 报文标识
     * @return 获取结果；DUPLICATE 表示该 packetId 已在途，调用方不应断开连接
     */
    public InboundQuota tryAcquireInbound(int packetId) {
        return tryAcquireInbound(inboundReceiveMaximum, packetId);
    }

    InboundQuota tryAcquireInbound(int maximum, int packetId) {
        int limit = maximum < 1 ? ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM : maximum;
        if (!inboundQuotaPacketIds.add(packetId)) {
            return InboundQuota.DUPLICATE;
        }
        for (; ; ) {
            int current = inboundInflight.get();
            if (current >= limit) {
                inboundQuotaPacketIds.remove(packetId);
                return InboundQuota.EXCEEDED;
            }
            if (inboundInflight.compareAndSet(current, current + 1)) {
                return InboundQuota.ACQUIRED;
            }
        }
    }

    /**
     * 释放指定报文持有的入站配额
     *
     * @param packetId 报文标识
     */
    public void releaseInbound(int packetId) {
        if (!inboundQuotaPacketIds.remove(packetId)) {
            return;
        }
        inboundInflight.updateAndGet(value -> value > 0 ? value - 1 : 0);
    }

    /**
     * 协议错误关闭：v5 先发 DISCONNECT 再关闭，v3 直接关闭
     *
     * @param reasonCode DISCONNECT reason code
     */
    public void closeWithDisconnect(byte reasonCode) {
        if (isV5()) {
            writeAndClose(MqttMessageBuilder.disconnectMessage(reasonCode));
        } else {
            close();
        }
    }

    /**
     * 当前会话是否已完成 v5 CONNECT
     *
     * @return 是否为 v5
     */
    public boolean isV5() {
        MqttSession current = this.session;
        return current != null
                && current.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel();
    }
```

在 `MqttConnection` 顶部 import：

```java
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.AccessLevel;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
```

- [ ] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttConnectionFlowControlTest test`
Expected: `Tests run: 2, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionFlowControlTest.java
git commit -m "feat(v5): 连接级入站 Receive Maximum 配额"
```

---

### Task 6: PUBLISH 入站流控与 ACK 释放

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java`（新建）

- [ ] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.message.impl;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PublishProcessorTest {

    @Test
    void qos2DuplicateIsDetectedBeforeCachingAgain() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttSession session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());

        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                7, "t/1", Unpooled.wrappedBuffer(new byte[]{1}));
        try {
            assertFalse(PublishProcessor.isQos2Duplicate(session, MqttQoS.EXACTLY_ONCE, 7));
            session.cacheQos2Msg(7, MessageUtils.wrapPublishMessage(message, MqttQoS.EXACTLY_ONCE, 0));
            assertTrue(PublishProcessor.isQos2Duplicate(session, MqttQoS.EXACTLY_ONCE, 7));
            assertFalse(PublishProcessor.isQos2Duplicate(session, MqttQoS.AT_LEAST_ONCE, 7));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest test`
Expected: 编译失败，提示 `isQos2Duplicate` 不存在。

- [ ] **Step 3: 给 `PublishProcessor` 加入判定与入站流程**

在类中加入：

```java
    /**
     * 判断是否为重复 QoS2 PUBLISH
     *
     * @param session  会话
     * @param qos      QoS
     * @param packetId 报文标识
     * @return 是否重复
     */
    static boolean isQos2Duplicate(MqttSession session, MqttQoS qos, int packetId) {
        return qos == MqttQoS.EXACTLY_ONCE && session.existQos2Msg(packetId);
    }
```

把 `process` 与 ACL 分支替换为：

```java
    @Override
    public void process(MessageWrapper<MqttPublishMessage> wrapper, MqttSession session, ContextView view) {
        ReceiveContext<?> context = view.get(ReceiveContext.class);
        try {
            MetricsManagerHolder.get().incrementPublishedMessages();
            MqttPublishMessage message = wrapper.getMessage();
            MqttConnection source = wrapper.getConnection();
            boolean external = source != null && !Boolean.TRUE.equals(session.getIsCluster());

            if (external) {
                int qos = message.fixedHeader().qosLevel().value();
                if (qos > source.getMaximumQos()) {
                    MetricsManagerHolder.get().recordDroppedMessage("qos_not_supported");
                    source.closeWithDisconnect(
                            MqttReasonCodes.Disconnect.QOS_NOT_SUPPORTED.byteValue());
                    return;
                }
                int packetId = message.variableHeader().packetId();
                if (isQos2Duplicate(session, message.fixedHeader().qosLevel(), packetId)) {
                    session.write(MqttMessageBuilder.publishRecMessage(packetId), false);
                    return;
                }
                MqttConnection.InboundQuota quota = source.isV5() && qos > 0
                        ? source.tryAcquireInbound(packetId) : MqttConnection.InboundQuota.ACQUIRED;
                if (quota == MqttConnection.InboundQuota.DUPLICATE) {
                    // 原在途报文会完成 ACK；此处抢先回成功会在 ACL 慢路径下导致 QoS2 丢消息
                    MetricsManagerHolder.get().recordDroppedMessage("inbound_duplicate_inflight");
                    return;
                }
                if (quota == MqttConnection.InboundQuota.EXCEEDED) {
                    MetricsManagerHolder.get().recordDroppedMessage("receive_maximum_exceeded");
                    source.closeWithDisconnect(
                            MqttReasonCodes.Disconnect.RECEIVE_MAXIMUM_EXCEEDED.byteValue());
                    return;
                }
            }

            processAcl(wrapper, session, context, source, message);
        } catch (Exception e) {
            log.error("error ", e);
        }
    }

    private void processAcl(MessageWrapper<MqttPublishMessage> wrapper, MqttSession session,
                            ReceiveContext<?> context, MqttConnection source, MqttPublishMessage message) {
        if (!session.getIsCluster()) {
            if (!context.getAclExecutor().requiresOffload()) {
                if (!context.getAclExecutor().checkInline(session, message.variableHeader().topicName(),
                        AclAction.PUBLISH)) {
                    rejectPublish(session, source, message);
                    log.debug("mqtt【{}】publish topic 【{}】 acl not authorized ",
                            session.getConnection(), message.variableHeader().topicName());
                    return;
                }
                processAuthorized(wrapper, session, context, source, message);
                return;
            }
            Object payload = message.payload();
            if (payload instanceof ByteBuf buf) {
                // 对抗 process 返回后 channel/dispatcher 释放 payload，保证 ACL 回调时仍可读
                buf.retain();
            }
            context.getAclExecutor().check(session, message.variableHeader().topicName(), AclAction.PUBLISH)
                    .whenComplete((passed, ex) -> scheduleOnPublish(() -> {
                        try {
                            if (!Boolean.TRUE.equals(passed)) {
                                rejectPublish(session, source, message);
                                log.debug("mqtt【{}】publish topic 【{}】 acl not authorized ",
                                        session.getConnection(), message.variableHeader().topicName());
                                return;
                            }
                            processAuthorized(wrapper, session, context, source, message);
                        } catch (Exception e) {
                            log.error("error ", e);
                        } finally {
                            if (payload instanceof ByteBuf buf) {
                                buf.release();
                            }
                        }
                    }));
            return;
        }
        processAuthorized(wrapper, session, context, source, message);
    }

    private void rejectPublish(MqttSession session, MqttConnection source, MqttPublishMessage message) {
        MqttQoS qos = message.fixedHeader().qosLevel();
        int packetId = message.variableHeader().packetId();
        sendRejectAck(session, qos, packetId);
        if (source != null && qos.value() > 0) {
            source.releaseInbound(packetId);
        }
    }

    private static void releaseInbound(MqttConnection source, MqttQoS qos, int packetId) {
        if (source != null && qos.value() > 0) {
            source.releaseInbound(packetId);
        }
    }
```

把 `processAuthorized` 的签名与 QoS 分支改为：

```java
    private void processAuthorized(MessageWrapper<MqttPublishMessage> wrapper,
                                   MqttSession session,
                                   ReceiveContext<?> context,
                                   MqttConnection source,
                                   MqttPublishMessage message) {
        // === 定向投递分支：平台向指定 clientId 设备下发消息 ===
        String clientId = wrapper.getClientId();
        if (clientId != null) {
            send(clientId, message, context);
            return;
        }

        TopicRegistry topicRegistry = context.getTopicRegistry();
        MessageRegistry messageRegistry = context.getMessageRegistry();
        MqttPublishVariableHeader header = message.variableHeader();
        Set<SubscribeTopic> topics = topicRegistry.getSubscribesByTopic(
                header.topicName(), message.fixedHeader().qosLevel());
        // 分发设备上报消息
        String topicName = header.topicName();
        if (!wrapper.getClustered() && !Event.CONNECT.topicName().equals(topicName)
                && !Event.CLOSE.topicName().equals(topicName)) {
            context.dispatch(d -> d.onPublish(PublishMessage.builder()
                            .clientId(session.getClientId())
                            .username(session.getUsername())
                            .topic(header.topicName())
                            .payload(MessageUtils.copyReleaseByteBuf(message.payload()))
                            .build())
                    .subscribeOn(contextHolder().getDispatchScheduler())
                    .subscribe());
        }
        // 缓存 Retain 消息
        if (message.fixedHeader().isRetain()) {
            messageRegistry.saveRetainMessage(RetainMessage.of(message));
        }
        // 集群节点消息广播
        if (session.getIsCluster()) {
            send(topics, message, messageRegistry);
            return;
        }
        // MQTT QoS 处理
        MqttQoS qos = message.fixedHeader().qosLevel();
        switch (qos) {
            case AT_LEAST_ONCE:
                // 先完成扇出，再回 PUBACK；PUBACK 提交后释放入站配额
                send(topics, message, messageRegistry);
                session.write(MqttMessageBuilder.publishAckMessage(header.packetId()), false);
                releaseInbound(source, qos, header.packetId());
                return;
            case EXACTLY_ONCE:
                if (!session.cacheQos2Msg(header.packetId(),
                        MessageUtils.wrapPublishMessage(message, qos, 0))) {
                    if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
                        session.write(MqttMessageBuilder.publishRecMessage(header.packetId(),
                                MqttReasonCodes.PubRec.QUOTA_EXCEEDED.byteValue()), false);
                    } else {
                        MetricsManagerHolder.get().recordDroppedMessage("qos2_quota_exceeded");
                    }
                    releaseInbound(source, qos, header.packetId());
                    return;
                }
                session.write(MqttMessageBuilder.publishRecMessage(header.packetId()), false);
                return;
            default:
                send(topics, message, messageRegistry);
                return;
        }
    }
```

顶部 import：

```java
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
```

- [ ] **Step 4: 在 `CommonProcessor` 释放入站 QoS2 配额**

在 PUBREL 分支的 `session.write(MqttMessageBuilder.publishCompMessage(...), false);` 之后加入：

```java
                MqttConnection pubrelSource = wrapper.getConnection();
                if (pmsg != null && pubrelSource != null) {
                    pubrelSource.releaseInbound(header2.messageId());
                }
```

`CommonProcessor` 已 import `MqttConnection`，无需新增。

- [ ] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=PublishProcessorTest,SubscribeProcessorTest test`
Expected: `Tests run: 2, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PublishProcessorTest.java
git commit -m "feat(v5): PUBLISH 入站执行 Maximum QoS 与 Receive Maximum"
```

---

### Task 7: 会话出站配额、待发队列与 PUBLISH 路由

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/PublishResult.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttSessionFlowControlTest.java`（新建）

- [ ] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttSessionFlowControlTest {

    private TimeAckManager ackManager;
    private RecordingConnection connection;
    private MqttSession session;

    @BeforeEach
    void setUp() {
        ackManager = new TimeAckManager(5, TimeUnit.SECONDS, 128);
        connection = new RecordingConnection(ackManager);
        session = MqttSession.placeholder(connection, ackManager);
        connection.attach(session);
    }

    @AfterEach
    void tearDown() {
        for (MqttPublishMessage message : connection.sent) {
            MessageUtils.safeRelease(message);
        }
        ackManager.stop();
    }

    @Test
    void pendingMessagesAreDrainedInFifoOrderAfterAck() {
        session.configureOutbound(1, 10);

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1)));
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2)));
        assertEquals(1, connection.sent.size());
        assertEquals(1, session.pendingCount());

        session.onOutboundAck(1, connection);

        assertEquals(2, connection.sent.size());
        assertEquals("t/2", connection.sent.get(1).variableHeader().topicName());
    }

    @Test
    void queueLimitDropsNewMessageAndRecordsOwnerLoss() {
        session.configureOutbound(1, 1);

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1)));
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2)));
        assertEquals(PublishResult.NOT_OWNER,
                session.sendPublish(publish("t/3", MqttQoS.AT_LEAST_ONCE, 3)));
        assertEquals(1, session.pendingCount());
    }

    @Test
    void notSentMessageIsQueuedAndDrainedLater() {
        session.configureOutbound(1, 10);
        connection.next = PublishResult.NOT_SENT;

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1)));
        assertEquals(1, session.pendingCount());
        assertTrue(connection.sent.isEmpty());

        connection.next = PublishResult.SUBMITTED;
        session.drainOutbound();
        assertEquals(1, connection.sent.size());
        assertEquals(0, session.pendingCount());
    }

    @Test
    void qos0MessageBypassesPendingQueue() {
        session.configureOutbound(1, 10);

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(publish("t/0", MqttQoS.AT_MOST_ONCE, 0)));
        assertEquals(1, connection.sent.size());
        assertEquals(0, session.pendingCount());
    }

    @Test
    void takeoverKeepsPendingButClearsInflight() {
        session.configureOutbound(1, 10);
        session.sendPublish(publish("t/1", MqttQoS.AT_LEAST_ONCE, 1));
        session.sendPublish(publish("t/2", MqttQoS.AT_LEAST_ONCE, 2));

        session.clearOutboundInflight();

        assertEquals(0, session.inflightCount());
        assertEquals(1, session.pendingCount());
    }

    private static MqttPublishMessage publish(String topic, MqttQoS qos, int packetId) {
        return MqttMessageBuilder.publishMessage(false, qos, packetId, topic,
                Unpooled.wrappedBuffer(new byte[]{1}));
    }

    private static final class RecordingConnection extends MqttConnection {

        private final List<MqttPublishMessage> sent = new ArrayList<>();
        private PublishResult next = PublishResult.SUBMITTED;

        private RecordingConnection(TimeAckManager ackManager) {
            super(null, ackManager);
        }

        @Override
        public PublishResult sendPublish(MqttPublishMessage message) {
            if (next == PublishResult.SUBMITTED) {
                sent.add(message);
            } else if (next == PublishResult.TOO_LARGE || next == PublishResult.NOT_OWNER) {
                MessageUtils.safeRelease(message);
            }
            return next;
        }
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttSessionFlowControlTest test`
Expected: 编译失败，提示 `configureOutbound` / `PublishResult` 不存在。

- [ ] **Step 3: 创建 `PublishResult`**

```java
package plus.jmqx.broker.mqtt.session;

/**
 * 出站 PUBLISH 结果与所有权契约
 *
 * @author maxid
 * @since 2026/12/3
 */
public enum PublishResult {

    /**
     * 已提交到连接，或已由会话转入待发队列；调用方不再持有消息
     */
    SUBMITTED,

    /**
     * 未提交，消息所有权仍在调用方（调用方可转待发队列）
     */
    NOT_SENT,

    /**
     * 超过客户端 Maximum Packet Size，消息已释放
     */
    TOO_LARGE,

    /**
     * 已失去连接/会话绑定或队列已满，消息已释放
     */
    NOT_OWNER
}
```

在 `MqttConnection` 中加入 B2 阶段的最小 `sendPublish`（B3 Task 13 再扩展别名与包大小）：

```java
    /**
     * 出站 PUBLISH 入口（B2：绑定校验、QoS0 直发、QoS&gt;0 注册重试）
     *
     * @param message 发布消息
     * @return 发送结果
     */
    public PublishResult sendPublish(MqttPublishMessage message) {
        MqttSession current = this.session;
        if (current == null || superseded || current.getMqttConnection() != this) {
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        if (Boolean.TRUE.equals(current.getIsCluster()) && !current.active()) {
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        if (message.fixedHeader().qosLevel().value() == 0) {
            if (submit(message)) {
                return PublishResult.SUBMITTED;
            }
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        int packetId = message.variableHeader().packetId();
        MqttMessage reply = null;
        Ack ack = null;
        if (timeAckManager != null) {
            reply = getReplyMqttMessage(message);
            ack = new RetryAck(current.generateId(MqttMessageType.PUBLISH, packetId),
                    5, 5, () -> submit(reply), timeAckManager,
                    () -> MessageUtils.safeRelease(reply));
            ack.start();
        }
        if (submit(message)) {
            return PublishResult.SUBMITTED;
        }
        if (ack != null) {
            ack.stop();
        }
        if (reply != null) {
            MessageUtils.safeRelease(reply);
        }
        return PublishResult.NOT_SENT;
    }

    /**
     * 解除出站别名固定（B2 没有别名表；B3 Task 13 替换为实际实现）
     *
     * @param packetId 报文标识
     */
    public void releaseOutboundAlias(int packetId) {
        // B2 阶段无别名状态
    }
```

在 `MqttConnection` 顶部 import：

```java
import plus.jmqx.broker.mqtt.session.PublishResult;
```

- [ ] **Step 4: 在 `MqttSession` 中实现出站流控**

在字段区加入（用 `@JsonIgnore`、`@EqualsAndHashCode.Exclude`、`@ToString.Exclude` 标注）：

```java
    @JsonIgnore
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private transient final Object outboundLock = new Object();

    @JsonIgnore
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private transient final Set<Integer> outboundInflight = ConcurrentHashMap.newKeySet();

    @JsonIgnore
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private transient final java.util.ArrayDeque<SessionMessage> outboundPending = new java.util.ArrayDeque<>();

    @JsonIgnore
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private volatile int clientReceiveMaximum = ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM;

    @JsonIgnore
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private volatile int maxPendingMessages = 10000;

    @JsonIgnore
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private transient boolean drainScheduled;
```

在 `setMaxInflightQos2` 之后加入：

```java
    /**
     * 应用客户端出站流控参数
     *
     * @param clientReceiveMaximum 客户端 Receive Maximum
     * @param maxPendingMessages   待发队列上限，0=不限制
     */
    public void configureOutbound(int clientReceiveMaximum, int maxPendingMessages) {
        this.clientReceiveMaximum = clientReceiveMaximum < 1
                ? ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM
                : Math.min(clientReceiveMaximum, ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM);
        this.maxPendingMessages = Math.max(0, maxPendingMessages);
    }

    /**
     * 出站 PUBLISH 统一入口
     * <p>
     * QoS0 直接提交；QoS1/2 受客户端 Receive Maximum 限制，配额不足或提交失败时
     * 转为 {@link SessionMessage} 进入 FIFO 待发队列。
     *
     * @param message 发布消息
     * @return 发送结果
     */
    public PublishResult sendPublish(MqttPublishMessage message) {
        MqttQoS qos = message.fixedHeader().qosLevel();
        MqttConnection current = this.mqttConnection;
        if (current == null) {
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        if (qos == MqttQoS.AT_MOST_ONCE) {
            return current.sendPublish(message);
        }
        int packetId = message.variableHeader().packetId();
        synchronized (outboundLock) {
            if (!outboundPending.isEmpty() || outboundInflight.size() >= clientReceiveMaximum) {
                return enqueue(message);
            }
            PublishResult result = current.sendPublish(message);
            switch (result) {
                case SUBMITTED:
                    outboundInflight.add(packetId);
                    return PublishResult.SUBMITTED;
                case NOT_SENT:
                    return enqueue(message);
                case TOO_LARGE:
                    return PublishResult.TOO_LARGE;
                case NOT_OWNER:
                default:
                    return PublishResult.NOT_OWNER;
            }
        }
    }

    /**
     * 公开排空入口（重连 CONNACK 后调用）
     */
    public void drainOutbound() {
        synchronized (outboundLock) {
            drainOutboundLocked();
        }
    }

    /**
     * ACK 释放出站配额并排空
     *
     * @param packetId 报文标识
     */
    public void onOutboundAck(int packetId) {
        onOutboundAck(packetId, null);
    }

    /**
     * ACK 释放出站配额并排空
     *
     * @param packetId 报文标识
     * @param source   来源连接（可空）
     */
    public void onOutboundAck(int packetId, MqttConnection source) {
        synchronized (outboundLock) {
            if (!outboundInflight.remove(packetId)) {
                return;
            }
            MqttConnection owner = source != null ? source : mqttConnection;
            if (owner != null) {
                owner.releaseOutboundAlias(packetId);
            }
            drainOutboundLocked();
        }
    }

    /**
     * 重试耗尽释放出站配额
     *
     * @param packetId 报文标识
     * @param owner    发送连接
     */
    public void onOutboundRetryExhausted(int packetId, MqttConnection owner) {
        synchronized (outboundLock) {
            if (outboundInflight.remove(packetId) && owner != null) {
                owner.releaseOutboundAlias(packetId);
            }
            drainOutboundLocked();
        }
    }

    /**
     * detach 时取出待发消息并清空出站态
     *
     * @return 待发消息（FIFO）
     */
    public List<SessionMessage> drainPendingForDetach() {
        synchronized (outboundLock) {
            List<SessionMessage> drained = new java.util.ArrayList<>(outboundPending);
            outboundPending.clear();
            outboundInflight.clear();
            return drained;
        }
    }

    /**
     * 清空出站配额（takeover）
     */
    public void clearOutboundInflight() {
        synchronized (outboundLock) {
            outboundInflight.clear();
        }
    }

    /**
     * 清空出站状态（destroy）
     */
    public void clearOutbound() {
        synchronized (outboundLock) {
            outboundPending.clear();
            outboundInflight.clear();
        }
    }

    /**
     * 待发消息数量
     *
     * @return 数量
     */
    public int pendingCount() {
        synchronized (outboundLock) {
            return outboundPending.size();
        }
    }

    /**
     * 出站飞行消息数量
     *
     * @return 数量
     */
    public int inflightCount() {
        synchronized (outboundLock) {
            return outboundInflight.size();
        }
    }

    private PublishResult enqueue(MqttPublishMessage message) {
        if (maxPendingMessages > 0 && outboundPending.size() >= maxPendingMessages) {
            log.warn("outbound pending queue full for [{}], drop topic={}", clientId,
                    message.variableHeader().topicName());
            MetricsManagerHolder.get().recordDroppedMessage("outbound_pending_full");
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        outboundPending.addLast(SessionMessage.of(clientId, message));
        MessageUtils.safeRelease(message);
        scheduleDrainRetryLocked();
        return PublishResult.SUBMITTED;
    }

    private void drainOutboundLocked() {
        while (!outboundPending.isEmpty() && outboundInflight.size() < clientReceiveMaximum) {
            MqttConnection current = this.mqttConnection;
            if (current == null || !current.isCurrent(this)) {
                return;
            }
            SessionMessage next = outboundPending.peekFirst();
            MqttPublishMessage message = next.toPublishMessage(this);
            int packetId = message.variableHeader().packetId();
            PublishResult result = current.sendPublish(message);
            if (result == PublishResult.SUBMITTED) {
                outboundPending.pollFirst();
                outboundInflight.add(packetId);
            } else if (result == PublishResult.TOO_LARGE) {
                outboundPending.pollFirst();
            } else if (result == PublishResult.NOT_SENT) {
                MessageUtils.safeRelease(message);
                scheduleDrainRetryLocked();
                return;
            } else {
                return;
            }
        }
    }

    private void scheduleDrainRetryLocked() {
        if (drainScheduled || timeAckManager == null) {
            return;
        }
        drainScheduled = true;
        try {
            timeAckManager.newTimeout(timeout -> {
                synchronized (outboundLock) {
                    drainScheduled = false;
                    drainOutboundLocked();
                }
            }, 1, TimeUnit.SECONDS);
        } catch (RuntimeException e) {
            drainScheduled = false;
            log.warn("schedule outbound drain retry failed for [{}]", clientId, e);
        }
    }
```

修改 `generateMessageId` 的可用性判断，并加有界扫描避免 ID 耗尽死循环：

```java
    public int generateMessageId() {
        for (int attempts = 0; attempts < MAX_PACKET_ID; attempts++) {
            int value = atomicInteger.incrementAndGet();
            if (value > MAX_PACKET_ID) {
                atomicInteger.compareAndSet(value, 0);
                continue;
            }
            if (!qos2MsgCache.containsKey(value) && !outboundInflight.contains(value)) {
                return value;
            }
        }
        log.warn("all packet IDs in use for [{}] ({}), skip publish", clientId, MAX_PACKET_ID);
        return -1;
    }
```

同时修正 `SessionMessage.toPublishMessage`：packetId < 0 时必须把 deliveryQos 降为 QoS0，不能发出 QoS>0/packetId=0 的非法报文。


修改 `write`，把 PUBLISH 路由到 `sendPublish`：

```java
    public boolean write(MqttMessage mqttMessage, boolean retry) {
        if (mqttMessage instanceof MqttPublishMessage publishMessage) {
            return sendPublish(publishMessage) == PublishResult.SUBMITTED;
        }
        MqttConnection current = this.mqttConnection;
        if (current == null) {
            MessageUtils.safeRelease(mqttMessage);
            return false;
        }
        return current.write(mqttMessage, retry);
    }
```

顶部 import：

```java
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import java.util.List;
import java.util.concurrent.TimeUnit;
```

在 `ConnectProcessor.doAfterAuthenticated` 的 `session` 创建成功后（`session.setMaxInflightQos2` 附近）加入：

```java
        session.configureOutbound(clientProperties.receiveMaximum(),
                maxPendingMessages(context.getConfiguration()));
```

- [ ] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttSessionFlowControlTest test`
Expected: `Tests run: 5, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/PublishResult.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttSession.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttSessionFlowControlTest.java
git commit -m "feat(v5): 会话级出站 Receive Maximum 与待发队列"
```

---

### Task 8: 离线回放接入会话出站流控

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java`

- [ ] **Step 1: 写失败测试**

在 `ConnectProcessorTest` 中追加：

```java
    @Test
    void offlineReplayUsesSessionOutboundQueue() {
        MqttConfiguration config = new MqttConfiguration();
        config.setSessionExpirySweepIntervalMillis(10L);
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection bound = MqttConnection.init(null, null);
            MqttSession session = manager.connect(bound, new ConnectRequest("offline-queue", null, null,
                    MqttVersion.MQTT_5.protocolLevel(), 60, false, 30, null)).session();
            session.configureOutbound(10, 10);
            messages.saveSessionMessage(SessionMessage.builder()
                    .clientId("offline-queue").topic("t/1").qos(1).body(new byte[]{1}).build());
            messages.saveSessionMessage(SessionMessage.builder()
                    .clientId("offline-queue").topic("t/2").qos(1).body(new byte[]{2}).build());

            ConnectProcessor.sendOfflineMessage(manager, messages, session, bound);

            // 连接不可写时由会话待发队列接管，不再把消息直接丢回离线队列
            assertEquals(2, session.pendingCount());
            assertTrue(messages.getSessionMessage("offline-queue").isEmpty());
        } finally {
            manager.shutdown();
        }
    }
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorTest#offlineReplayUsesSessionOutboundQueue test`
Expected: 新测试失败（`sendOfflineMessage` 仍直接调用 `connection.tryWrite`，会话待发队列为空）。

- [ ] **Step 3: 修改 `sendOfflineMessage`**

```java
    static void sendOfflineMessage(SessionManager sessionManager, MessageRegistry messageRegistry,
                                   MqttSession session, MqttConnection connection) {
        List<SessionMessage> messages = messageRegistry.getSessionMessage(session.getClientId());
        if (messages == null || messages.isEmpty()) {
            return;
        }
        int index = 0;
        for (; index < messages.size(); index++) {
            if (!connection.isCurrent(session)) {
                break;
            }
            SessionMessage message = messages.get(index);
            PublishResult result = session.sendPublish(message.toPublishMessage(session));
            if (result == PublishResult.SUBMITTED || result == PublishResult.TOO_LARGE) {
                continue;
            }
            break;
        }
        if (index < messages.size()) {
            sessionManager.requeue(session, messages.subList(index, messages.size()));
        }
    }
```

顶部 import：

```java
import plus.jmqx.broker.mqtt.session.PublishResult;
```

在 `ok` 的 `sendOfflineMessage(...)` 之后加入：

```java
        session.drainOutbound();
```

- [ ] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorTest test`
Expected: `Tests run: 15, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java
git commit -m "feat(v5): 离线回放走会话出站流控"
```

---

### Task 9: ACK 释放出站配额与失败 PUBREC

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishAckProcessor.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PubRecTest.java`（新建）

- [ ] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PubRecTest {

    @Test
    void failedPubRecReleasesOutboundWithoutPubRel() {
        assertTrue(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x97)));
        assertFalse(CommonProcessor.isFailedPubRec(pubRec(3, (byte) 0x00)));
    }

    private static MqttPubAckMessage pubRec(int messageId, byte reasonCode) {
        MqttFixedHeader fixed = new MqttFixedHeader(
                MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 0x02);
        MqttPubReplyMessageVariableHeader header = new MqttPubReplyMessageVariableHeader(
                messageId, reasonCode, MqttProperties.NO_PROPERTIES);
        return new MqttPubAckMessage(fixed, header);
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=PubRecTest test`
Expected: 编译失败，提示 `isFailedPubRec` 不存在。

- [ ] **Step 3: 修改 `PublishAckProcessor`**

把 `process` 方法体改为：

```java
    @Override
    public void process(MessageWrapper<MqttPubAckMessage> wrapper, MqttSession session, ContextView view) {
        ReceiveContext<?> context = view.get(ReceiveContext.class);
        MqttPubAckMessage message = wrapper.getMessage();
        MqttMessageIdVariableHeader header = message.variableHeader();
        int messageId = header.messageId();
        Ack ack = context.getTimeAckManager().getAck(session.generateId(MqttMessageType.PUBLISH, messageId));
        Optional.ofNullable(ack).ifPresent(Ack::stop);
        session.onOutboundAck(messageId, wrapper.getConnection());
    }
```

- [ ] **Step 4: 修改 `CommonProcessor`**

在类中加入：

```java
    /**
     * 判断 PUBREC 是否为失败原因码
     *
     * @param message PUBREC
     * @return reason code >= 0x80
     */
    static boolean isFailedPubRec(io.netty.handler.codec.mqtt.MqttMessage message) {
        if (message.variableHeader() instanceof io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader reply) {
            return (reply.reasonCode() & 0xFF) >= 0x80;
        }
        return false;
    }
```

把 PUBREC 分支替换为：

```java
            case PUBREC:
                // QoS 2 step 1
                MqttMessageIdVariableHeader header1 = (MqttMessageIdVariableHeader) message.variableHeader();
                Ack ack1 = context.getTimeAckManager().getAck(
                        session.generateId(MqttMessageType.PUBLISH, header1.messageId()));
                Optional.ofNullable(ack1).ifPresent(Ack::stop);
                if (isFailedPubRec(message)) {
                    session.onOutboundAck(header1.messageId(), wrapper.getConnection());
                    break;
                }
                session.write(MqttMessageBuilder.publishRelMessage(header1.messageId()), true);
                break;
```

把 PUBCOMP 分支替换为：

```java
            case PUBCOMP:
                // QoS 2 step 3
                MqttMessageIdVariableHeader header3 = (MqttMessageIdVariableHeader) message.variableHeader();
                Ack ack3 = context.getTimeAckManager().getAck(
                        session.generateId(MqttMessageType.PUBREL, header3.messageId()));
                Optional.ofNullable(ack3).ifPresent(Ack::stop);
                session.onOutboundAck(header3.messageId(), wrapper.getConnection());
                break;
```

- [ ] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=PubRecTest,MqttSessionFlowControlTest test`
Expected: `Tests run: 6, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/PublishAckProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/CommonProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/PubRecTest.java
git commit -m "feat(v5): ACK 释放出站配额并处理失败 PUBREC"
```

---

### Task 10: 断连、接管与销毁的出站队列处理

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java`

- [ ] **Step 1: 写失败测试**

在 `DefaultSessionManagerTest` 中追加：

```java
    @Test
    void detachMovesPendingMessagesToOfflineQueue() {
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("queue-detach", false, 30)).session();
            session.configureOutbound(1, 10);
            MqttPublishMessage message = plus.jmqx.broker.mqtt.message.MqttMessageBuilder.publishMessage(
                    false, MqttQoS.AT_LEAST_ONCE, 1, "q/t",
                    io.netty.buffer.Unpooled.wrappedBuffer(new byte[]{1}));
            session.sendPublish(message);

            manager.detach(connection);

            assertEquals(1, messages.getSessionMessage("queue-detach").size());
            assertEquals(0, session.pendingCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void takeoverKeepsPendingMessages() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession session = manager.connect(first, request("queue-takeover", false, 30)).session();
            session.configureOutbound(1, 10);
            session.sendPublish(plus.jmqx.broker.mqtt.message.MqttMessageBuilder.publishMessage(
                    false, MqttQoS.AT_LEAST_ONCE, 1, "q/t",
                    io.netty.buffer.Unpooled.wrappedBuffer(new byte[]{1})));

            MqttConnection second = MqttConnection.init(null, null);
            manager.connect(second, request("queue-takeover", false, 30));

            assertEquals(1, session.pendingCount());
            assertEquals(0, session.inflightCount());
        } finally {
            manager.shutdown();
        }
    }
```

补充 import：

```java
import io.netty.handler.codec.mqtt.MqttPublishMessage;
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest#detachMovesPendingMessagesToOfflineQueue+takeoverKeepsPendingMessages test`
Expected: 两个测试失败：detach 后离线队列为空 / takeover 后 pending 为 0。

- [ ] **Step 3: 修改 `DefaultSessionManager`**

在 `detachInternal` 的 `session.clearConnectionState();` 之后加入：

```java
        List<SessionMessage> pending = session.drainPendingForDetach();
        if (session.getSessionPersistent()) {
            requeue(session, pending);
        }
```

在 `takeover` 的 `session.clearConnectionState();` 之后加入：

```java
        session.clearOutboundInflight();
```

在 `destroyInternal` 的 `session.clearConnectionState();` 之前加入：

```java
        session.clearOutbound();
```

- [ ] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=DefaultSessionManagerTest test`
Expected: 全部通过，`BUILD SUCCESS`。

- [ ] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/session/DefaultSessionManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/session/DefaultSessionManagerTest.java
git commit -m "feat(v5): 断连转离线与接管保留待发队列"
```

---

## B3 Topic Alias + Maximum Packet Size

### Task 11: `MqttPacketSize` 编码大小计算

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MqttPacketSize.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MqttPacketSizeTest.java`

- [ ] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.util;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.AttributeKey;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CONTENT_TYPE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.CORRELATION_DATA;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttPacketSizeTest {

    @Test
    void publishSizeMatchesNettyV5Encoding() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), 3));
        properties.add(new MqttProperties.StringProperty(CONTENT_TYPE.value(), "text/plain"));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        properties.add(new MqttProperties.BinaryProperty(CORRELATION_DATA.value(), new byte[]{1, 2, 3}));

        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                7, "a/b", Unpooled.wrappedBuffer(new byte[]{1, 2, 3}), properties);
        try {
            assertEquals(encodedBytes(message), MqttPacketSize.publishSize(message,
                    MqttVersion.MQTT_5.protocolLevel()));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void connAckSizeMatchesNettyV5Encoding() {
        MqttConnAckMessage ack = MqttMessageBuilder.connectAckMessage(
                MqttConnectReturnCode.CONNECTION_ACCEPTED, MqttVersion.MQTT_5.protocolLevel(),
                false, null, ServerCapabilities.defaults());
        assertEquals(encodedBytes(ack), MqttPacketSize.connAckSize(ack,
                MqttVersion.MQTT_5.protocolLevel()));
    }

    private static int encodedBytes(MqttMessage message) {
        EmbeddedChannel channel = new EmbeddedChannel(MqttEncoder.INSTANCE);
        channel.attr(AttributeKey.valueOf("NETTY_CODEC_MQTT_VERSION")).set(MqttVersion.MQTT_5);
        try {
            assertTrue(channel.writeOutbound(message));
            ByteBuf encoded = channel.readOutbound();
            try {
                return encoded.readableBytes();
            } finally {
                encoded.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttPacketSizeTest test`
Expected: 编译失败，提示 `MqttPacketSize` 不存在。

- [ ] **Step 3: 实现 `MqttPacketSize`**

```java
package plus.jmqx.broker.mqtt.util;

import io.netty.buffer.ByteBufUtil;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttVersion;

import java.util.List;

/**
 * MQTT 报文编码后大小计算（与 Netty MqttEncoder 对齐）
 *
 * @author maxid
 * @since 2026/12/3
 */
public final class MqttPacketSize {

    private MqttPacketSize() {
    }

    /**
     * 计算 PUBLISH 编码后字节数
     *
     * @param message         发布消息
     * @param protocolVersion 目标协议版本
     * @return 字节数
     */
    public static int publishSize(MqttPublishMessage message, byte protocolVersion) {
        MqttPublishVariableHeader header = message.variableHeader();
        int variableHeader = 2 + ByteBufUtil.utf8Bytes(header.topicName())
                + (message.fixedHeader().qosLevel().value() > 0 ? 2 : 0)
                + propertiesSize(header.properties(), protocolVersion);
        return packetSize(variableHeader + message.payload().readableBytes());
    }

    /**
     * 计算 CONNACK 编码后字节数
     *
     * @param message         CONNACK
     * @param protocolVersion 目标协议版本
     * @return 字节数
     */
    public static int connAckSize(MqttConnAckMessage message, byte protocolVersion) {
        int properties = propertiesSize(message.variableHeader().properties(), protocolVersion);
        return packetSize(2 + properties);
    }

    private static int packetSize(int variablePart) {
        return 1 + variableLengthSize(variablePart) + variablePart;
    }

    private static int propertiesSize(MqttProperties properties, byte protocolVersion) {
        if (protocolVersion != MqttVersion.MQTT_5.protocolLevel()) {
            return 0;
        }
        int encoded = 0;
        if (properties != null) {
            for (MqttProperties.MqttProperty<?> property : properties.listAll()) {
                MqttProperties.MqttPropertyType type =
                        MqttProperties.MqttPropertyType.valueOf(property.propertyId());
                int idSize = variableLengthSize(property.propertyId());
                switch (type) {
                    case PAYLOAD_FORMAT_INDICATOR:
                    case REQUEST_PROBLEM_INFORMATION:
                    case REQUEST_RESPONSE_INFORMATION:
                    case MAXIMUM_QOS:
                    case RETAIN_AVAILABLE:
                    case WILDCARD_SUBSCRIPTION_AVAILABLE:
                    case SUBSCRIPTION_IDENTIFIER_AVAILABLE:
                    case SHARED_SUBSCRIPTION_AVAILABLE:
                        encoded += idSize + 1;
                        break;
                    case SERVER_KEEP_ALIVE:
                    case RECEIVE_MAXIMUM:
                    case TOPIC_ALIAS_MAXIMUM:
                    case TOPIC_ALIAS:
                        encoded += idSize + 2;
                        break;
                    case PUBLICATION_EXPIRY_INTERVAL:
                    case SESSION_EXPIRY_INTERVAL:
                    case WILL_DELAY_INTERVAL:
                    case MAXIMUM_PACKET_SIZE:
                        encoded += idSize + 4;
                        break;
                    case SUBSCRIPTION_IDENTIFIER:
                        encoded += idSize + variableLengthSize(
                                ((MqttProperties.IntegerProperty) property).value());
                        break;
                    case CONTENT_TYPE:
                    case RESPONSE_TOPIC:
                    case ASSIGNED_CLIENT_IDENTIFIER:
                    case AUTHENTICATION_METHOD:
                    case RESPONSE_INFORMATION:
                    case SERVER_REFERENCE:
                    case REASON_STRING:
                        encoded += idSize + 2 + ByteBufUtil.utf8Bytes(
                                ((MqttProperties.StringProperty) property).value());
                        break;
                    case USER_PROPERTY:
                        List<MqttProperties.StringPair> pairs =
                                ((MqttProperties.UserProperties) property).value;
                        for (MqttProperties.StringPair pair : pairs) {
                            encoded += idSize + 2 + ByteBufUtil.utf8Bytes(pair.key)
                                    + 2 + ByteBufUtil.utf8Bytes(pair.value);
                        }
                        break;
                    case CORRELATION_DATA:
                    case AUTHENTICATION_DATA:
                        encoded += idSize + 2 + ((MqttProperties.BinaryProperty) property).value().length;
                        break;
                    default:
                        throw new IllegalArgumentException("unknown MQTT property: " + type);
                }
            }
        }
        // v5 即使属性为空也会编码一个 0 长度的 Variable Byte Integer
        return variableLengthSize(encoded) + encoded;
    }

    /**
     * Variable Byte Integer 编码长度
     *
     * @param value 值
     * @return 1..4
     */
    static int variableLengthSize(int value) {
        if (value < 0) {
            throw new IllegalArgumentException("negative length: " + value);
        }
        if (value < 128) {
            return 1;
        }
        if (value < 16384) {
            return 2;
        }
        if (value < 2097152) {
            return 3;
        }
        return 4;
    }
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttPacketSizeTest test`
Expected: `Tests run: 2, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/util/MqttPacketSize.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/util/MqttPacketSizeTest.java
git commit -m "feat(v5): 对齐 Netty 的报文编码后大小计算"
```

---

### Task 12: 入站 Topic Alias 解析与消息重写

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/TopicAliasTest.java`

- [ ] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicAliasTest {

    private MqttConnection connection;
    private MqttSession session;

    @BeforeEach
    void setUp() {
        connection = MqttConnection.init(null, null);
        session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 4, null, true, false),
                0, 10, 0);
    }

    @AfterEach
    void tearDown() {
        // no shared buffers retained by these tests
    }

    @Test
    void aliasWithTopicMapsAndRewritesMessage() {
        MqttPublishMessage original = publish("alias/one", alias(1));
        MqttConnection.InboundPublish result = connection.resolveInboundPublish(original);
        try {
            assertTrue(result.ok());
            assertNotSame(original, result.message());
            assertEquals("alias/one", result.message().variableHeader().topicName());
            assertEquals(null, result.message().variableHeader().properties().getProperty(TOPIC_ALIAS.value()));
        } finally {
            MessageUtils.safeRelease(result.message());
            MessageUtils.safeRelease(original);
        }
    }

    @Test
    void emptyTopicResolvesFromExistingAlias() {
        MqttPublishMessage first = publish("alias/two", alias(1));
        MqttConnection.InboundPublish mapped = connection.resolveInboundPublish(first);
        MessageUtils.safeRelease(mapped.message());
        MessageUtils.safeRelease(first);

        MqttPublishMessage second = publish("", alias(1));
        MqttConnection.InboundPublish resolved = connection.resolveInboundPublish(second);
        try {
            assertTrue(resolved.ok());
            assertEquals("alias/two", resolved.message().variableHeader().topicName());
        } finally {
            MessageUtils.safeRelease(resolved.message());
            MessageUtils.safeRelease(second);
        }
    }

    @Test
    void invalidAndUnknownAliasReturnProtocolErrorCodes() {
        MqttPublishMessage outOfRange = publish("alias/three", alias(5));
        try {
            assertEquals((byte) 0x94, connection.resolveInboundPublish(outOfRange).errorCode());
        } finally {
            MessageUtils.safeRelease(outOfRange);
        }

        MqttPublishMessage unknown = publish("", alias(2));
        try {
            assertEquals((byte) 0x82, connection.resolveInboundPublish(unknown).errorCode());
        } finally {
            MessageUtils.safeRelease(unknown);
        }

        MqttPublishMessage emptyWithoutAlias = publish("", MqttProperties.NO_PROPERTIES);
        try {
            assertEquals((byte) 0x82, connection.resolveInboundPublish(emptyWithoutAlias).errorCode());
        } finally {
            MessageUtils.safeRelease(emptyWithoutAlias);
        }
    }

    private static MqttProperties alias(int value) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), value));
        return properties;
    }

    private static MqttPublishMessage publish(String topic, MqttProperties properties) {
        return new MqttPublishMessage(
                new io.netty.handler.codec.mqtt.MqttFixedHeader(
                        io.netty.handler.codec.mqtt.MqttMessageType.PUBLISH, false,
                        MqttQoS.AT_MOST_ONCE, false, 0),
                new MqttPublishVariableHeader(topic, 0, properties),
                Unpooled.wrappedBuffer(new byte[]{1}));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=TopicAliasTest test`
Expected: 编译失败，提示 `resolveInboundPublish` / `InboundPublish` 不存在。

- [ ] **Step 3: 在 `MqttConnection` 中实现入站别名**

在字段区加入：

```java
    private final java.util.Map<Integer, String> inboundTopicAliases =
            new java.util.concurrent.ConcurrentHashMap<>();
```

在 `releaseInbound` 之后加入：

```java
    /**
     * 入站 Topic Alias 解析结果
     *
     * @param message   重写后的消息（无别名时与原消息相同）
     * @param errorCode 0=成功；否则为 DISCONNECT reason code
     */
    public record InboundPublish(MqttPublishMessage message, byte errorCode) {

        /**
         * 是否成功
         *
         * @return true 成功
         */
        public boolean ok() {
            return errorCode == 0;
        }
    }

    /**
     * 解析入站 Topic Alias 并移除该属性
     *
     * @param message 原始 PUBLISH
     * @return 解析结果；失败时 message 为原消息
     */
    public InboundPublish resolveInboundPublish(MqttPublishMessage message) {
        MqttSession current = this.session;
        if (current == null || current.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()) {
            return new InboundPublish(message, (byte) 0);
        }
        MqttPublishVariableHeader header = message.variableHeader();
        String topic = header.topicName();
        boolean topicEmpty = topic == null || topic.isEmpty();
        Integer alias = MqttPropertiesUtils.getInt(header.properties(),
                MqttProperties.MqttPropertyType.TOPIC_ALIAS);
        if (alias == null) {
            return topicEmpty
                    ? new InboundPublish(message, (byte) 0x82) : new InboundPublish(message, (byte) 0);
        }
        if (alias < 1 || alias > inboundTopicAliasLimit) {
            return new InboundPublish(message, (byte) 0x94);
        }
        if (topicEmpty) {
            topic = inboundTopicAliases.get(alias);
            if (topic == null) {
                return new InboundPublish(message, (byte) 0x82);
            }
        } else {
            inboundTopicAliases.put(alias, topic);
        }
        MqttPublishMessage rewritten = new MqttPublishMessage(message.fixedHeader(),
                new MqttPublishVariableHeader(topic, header.packetId(),
                        copyWithoutTopicAlias(header.properties())),
                // 不新增引用：入站框架随后会释放原消息，dispatch 时 HeadIntercept 会 retain 保活
                message.payload().duplicate());
        return new InboundPublish(rewritten, (byte) 0);
    }

    private static MqttProperties copyWithoutTopicAlias(MqttProperties source) {
        MqttProperties copy = new MqttProperties();
        if (source != null) {
            for (MqttProperties.MqttProperty<?> property : source.listAll()) {
                if (property.propertyId() != MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()) {
                    copy.add(property);
                }
            }
        }
        return copy;
    }
```

顶部 import：

```java
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;
```

- [ ] **Step 4: 在 `MqttReceiveContext` 的入站事件循环中解析别名**

把 `apply` 中 `subscribe` 的 lambda 替换为：

```java
                        mqttMessage -> {
                            // 连接已被接管/销毁时，currentSession 为 null 或不再是当前绑定；丢弃迟到入站消息
                            MqttSession current = connection.currentSession();
                            if (current == null || !connection.isCurrent(current)) {
                                return;
                            }
                            MqttMessage effective = resolveInboundAlias(connection, current, mqttMessage);
                            if (effective == null) {
                                return;
                            }
                            // 在入站事件循环同步记录 DISCONNECT 意图，避免 TCP 关闭先于 control 线程处理
                            if (shouldRecordDisconnect(current, effective)) {
                                connection.recordDisconnect(MqttDisconnectInfo.from(effective));
                            }
                            this.accept(connection,
                                    new MessageWrapper<>(effective, System.currentTimeMillis(), Boolean.FALSE));
                        },
```

在 `shouldRecordDisconnect` 之后加入：

```java
    /**
     * 在连接事件循环内解析入站 Topic Alias，保证别名表更新顺序与报文顺序一致
     *
     * @param connection 连接
     * @param session    当前会话
     * @param message    入站消息
     * @return 重写后的消息；协议错误已关闭连接时返回 null
     */
    static MqttMessage resolveInboundAlias(MqttConnection connection, MqttSession session,
                                           MqttMessage message) {
        if (!(message instanceof MqttPublishMessage publish)
                || session.getStatus() != SessionStatus.ONLINE
                || session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()) {
            return message;
        }
        MqttConnection.InboundPublish resolved = connection.resolveInboundPublish(publish);
        if (!resolved.ok()) {
            MetricsManagerHolder.get().recordDroppedMessage(
                    (resolved.errorCode() & 0xFF) == 0x94 ? "topic_alias_invalid" : "protocol_error");
            // 原始 PUBLISH 由入站框架（Reactor FluxReceive）在 onNext 返回后释放，这里不要重复释放
            connection.closeWithDisconnect(resolved.errorCode());
            return null;
        }
        if (resolved.message() != publish) {
            // duplicate() 与原消息共享 refCnt；HeadIntercept 在 dispatch 时 retain，
            // 后续由 dispatcher 释放；原始报文由入站框架释放，这里不要重复释放
            return resolved.message();
        }
        return message;
    }
```

顶部 import：

```java
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.util.MessageUtils;
```

- [ ] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=TopicAliasTest test`
Expected: `Tests run: 3, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/TopicAliasTest.java
git commit -m "feat(v5): 入站 Topic Alias 解析与重写"
```

---

### Task 13: 出站 Topic Alias、`sendPublish` 与包大小检查

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`（替换 Task 7 的最小 `sendPublish`）
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionOutboundAliasTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionFlowControlTest.java`（追加）

- [ ] **Step 1: 写失败测试**

新建 `MqttConnectionOutboundAliasTest`：

```java
package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.netty.Connection;

import java.util.concurrent.TimeUnit;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class MqttConnectionOutboundAliasTest {

    private TimeAckManager ackManager;
    private Connection nettyConnection;
    private EmbeddedChannel channel;
    private MqttConnection connection;
    private MqttSession session;

    @BeforeEach
    void setUp() {
        ackManager = new TimeAckManager(5, TimeUnit.SECONDS, 128);
        channel = new EmbeddedChannel();
        nettyConnection = Connection.from(channel);
        connection = MqttConnection.init(nettyConnection, ackManager);
        session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 16, null, true, false),
                0, 10, 4);
        session.configureOutbound(10, 10);
    }

    @AfterEach
    void tearDown() {
        ackManager.stop();
        nettyConnection.dispose();
        channel.finishAndReleaseAll();
    }

    @Test
    void outboundAliasIsAllocatedThenReusedWithEmptyTopic() {
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("out/one", 1, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage first = channel.readOutbound();
        try {
            assertEquals("out/one", first.variableHeader().topicName());
            assertEquals(1, aliasOf(first));
        } finally {
            MessageUtils.safeRelease(first);
        }

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("out/one", 2, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage second = channel.readOutbound();
        try {
            assertEquals("", second.variableHeader().topicName());
            assertEquals(1, aliasOf(second));
        } finally {
            MessageUtils.safeRelease(second);
        }
    }

    @Test
    void pinnedAliasIsNotEvictedUntilAck() {
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 16, null, true, false),
                0, 10, 1);

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("pin/one", 9, MqttQoS.AT_LEAST_ONCE)));
        MqttPublishMessage first = channel.readOutbound();
        try {
            assertEquals("pin/one", first.variableHeader().topicName());
            assertEquals(1, aliasOf(first));
        } finally {
            MessageUtils.safeRelease(first);
        }

        // alias 1 被 QoS1 消息固定，新 topic 只能退化为完整 topic、不带 alias
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("pin/two", 10, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage second = channel.readOutbound();
        try {
            assertEquals("pin/two", second.variableHeader().topicName());
            assertNull(second.variableHeader().properties().getProperty(TOPIC_ALIAS.value()));
        } finally {
            MessageUtils.safeRelease(second);
        }

        session.onOutboundAck(9, connection);

        // 解除固定后 alias 1 可复用
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("pin/three", 11, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage third = channel.readOutbound();
        try {
            assertEquals("pin/three", third.variableHeader().topicName());
            assertEquals(1, aliasOf(third));
        } finally {
            MessageUtils.safeRelease(third);
        }
    }

    private static int aliasOf(MqttPublishMessage message) {
        return ((MqttProperties.IntegerProperty) message.variableHeader().properties()
                .getProperty(TOPIC_ALIAS.value())).value();
    }

    private static MqttPublishMessage publish(String topic, int packetId, MqttQoS qos) {
        return new MqttPublishMessage(
                new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, false, 0),
                new MqttPublishVariableHeader(topic, packetId, MqttProperties.NO_PROPERTIES),
                Unpooled.wrappedBuffer(new byte[]{1}));
    }
}
```

在 `MqttConnectionFlowControlTest` 中追加：

```java
    @Test
    void supersededConnectionReturnsNotOwner() {
        MqttConnection connection = MqttConnection.init(null, null);
        MqttPublishMessage message = MqttMessageBuilder.publishMessage(
                false, MqttQoS.AT_LEAST_ONCE, 1, "t", Unpooled.wrappedBuffer(new byte[]{1}));

        connection.markSuperseded();

        assertEquals(PublishResult.NOT_OWNER, connection.sendPublish(message));
    }

    @Test
    void packetLargerThanClientMaximumIsRejected() {
        MqttConnection connection = MqttConnection.init(null, null);
        connection.getSession().setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        connection.configureFlowControl(
                new ServerCapabilities(1024, 10, 2, 16, null, true, false), 10, 10, 0);

        MqttPublishMessage message = MqttMessageBuilder.publishMessage(
                false, MqttQoS.AT_LEAST_ONCE, 1, "topic", Unpooled.wrappedBuffer(new byte[64]));

        assertEquals(PublishResult.TOO_LARGE, connection.sendPublish(message));
    }
```

`MqttConnectionFlowControlTest` 需要 import：

```java
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import static org.junit.jupiter.api.Assertions.assertEquals;
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttConnectionOutboundAliasTest,MqttConnectionFlowControlTest test`
Expected: 编译失败，提示 `OutboundAlias` 不存在，或包大小测试返回 `SUBMITTED`。

- [ ] **Step 3: 在 `MqttConnection` 中实现出站别名与 `sendPublish`**

先删除 Task 7 中的最小 `sendPublish` 与空的 `releaseOutboundAlias`，用本步骤的完整实现替换。

字段区加入：

```java
    private final Object outboundAliasLock = new Object();
    private final java.util.LinkedHashMap<Integer, TopicAliasEntry> outboundAliasEntries =
            new java.util.LinkedHashMap<>(16, 0.75f, true);
    private final java.util.Map<String, Integer> outboundAliasByTopic = new java.util.HashMap<>();
    private final java.util.Map<Integer, Integer> outboundAliasByPacketId =
            new java.util.concurrent.ConcurrentHashMap<>();
    private int nextOutboundAlias = 1;
```

在类末尾加入：

```java
    /**
     * 出站别名结果
     *
     * @param message 应用别名后的消息
     * @param alias   使用的 alias；0 表示未使用
     * @param mapped  是否新建了 topic 映射
     */
    public record OutboundAlias(MqttPublishMessage message, int alias, boolean mapped) {
    }

    private static final class TopicAliasEntry {
        private final String topic;
        private int pinCount;

        private TopicAliasEntry(String topic) {
            this.topic = topic;
        }
    }

    /**
     * 出站 PUBLISH 统一入口
     * <p>
     * 先应用 Topic Alias，再按客户端 Maximum Packet Size 检查；QoS&gt;0 注册重试并固定别名。
     *
     * @param message 发布消息
     * @return 发送结果
     */
    public PublishResult sendPublish(MqttPublishMessage message) {
        MqttSession current = this.session;
        if (current == null || superseded || current.getMqttConnection() != this) {
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        if (Boolean.TRUE.equals(current.getIsCluster()) && !current.active()) {
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }

        OutboundAlias alias = applyOutboundAlias(message);
        MqttPublishMessage outbound = alias.message();
        if (clientMaximumPacketSize > 0) {
            int size;
            try {
                size = MqttPacketSize.publishSize(outbound, current.getProtocolVersion());
            } catch (RuntimeException e) {
                log.warn("cannot compute PUBLISH size for [{}], drop topic={}", current.getClientId(),
                        outbound.variableHeader().topicName(), e);
                MetricsManagerHolder.get().recordDroppedMessage("outbound_packet_too_large");
                rollbackAlias(alias);
                releaseCandidate(message, outbound);
                MessageUtils.safeRelease(message);
                return PublishResult.TOO_LARGE;
            }
            if (size > clientMaximumPacketSize) {
                log.warn("outbound PUBLISH too large for [{}]: size={}, limit={}, topic={}",
                        current.getClientId(), size, clientMaximumPacketSize,
                        outbound.variableHeader().topicName());
                MetricsManagerHolder.get().recordDroppedMessage("outbound_packet_too_large");
                rollbackAlias(alias);
                releaseCandidate(message, outbound);
                MessageUtils.safeRelease(message);
                return PublishResult.TOO_LARGE;
            }
        }

        if (message.fixedHeader().qosLevel().value() == 0) {
            if (submit(outbound)) {
                releaseOriginalIfRewritten(message, outbound);
                return PublishResult.SUBMITTED;
            }
            rollbackAlias(alias);
            releaseCandidate(message, outbound);
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }

        int packetId = message.variableHeader().packetId();
        pinOutboundAlias(alias, packetId);
        MqttMessage reply = null;
        Ack ack = null;
        if (timeAckManager != null) {
            reply = getReplyMqttMessage(outbound);
            long generation = current.getGeneration();
            MqttSession owner = current;
            MqttMessage retryCopy = reply;
            ack = new RetryAck(current.generateId(MqttMessageType.PUBLISH, packetId),
                    5, 5, () -> submit(retryCopy), timeAckManager,
                    () -> MessageUtils.safeRelease(retryCopy),
                    () -> {
                        if (owner.getGeneration() == generation) {
                            owner.onOutboundRetryExhausted(packetId, this);
                        } else {
                            releaseOutboundAlias(packetId);
                        }
                    });
            ack.start();
        }
        if (submit(outbound)) {
            releaseOriginalIfRewritten(message, outbound);
            return PublishResult.SUBMITTED;
        }

        if (ack != null) {
            ack.stop();
        }
        if (reply != null) {
            MessageUtils.safeRelease(reply);
        }
        releaseOutboundAlias(packetId);
        rollbackAlias(alias);
        releaseCandidate(message, outbound);
        // 原消息保留完整 topic，调用方可安全转入待发队列
        return PublishResult.NOT_SENT;
    }

    /**
     * 回滚尚未发送成功的新建 topic 映射，避免客户端从未收到别名却收到空 topic
     *
     * @param alias 出站别名结果
     */
    private void rollbackAlias(OutboundAlias alias) {
        if (!alias.mapped() || alias.alias() == 0) {
            return;
        }
        String topic = alias.message().variableHeader().topicName();
        synchronized (outboundAliasLock) {
            TopicAliasEntry entry = outboundAliasEntries.get(alias.alias());
            if (entry != null && entry.pinCount == 0 && entry.topic.equals(topic)) {
                outboundAliasEntries.remove(alias.alias());
                outboundAliasByTopic.remove(topic);
            }
        }
    }

    private OutboundAlias applyOutboundAlias(MqttPublishMessage message) {
        MqttSession current = this.session;
        if (outboundTopicAliasLimit <= 0 || current == null
                || current.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel()) {
            return new OutboundAlias(message, 0, false);
        }
        String topic = message.variableHeader().topicName();
        if (topic == null || topic.isEmpty()) {
            return new OutboundAlias(message, 0, false);
        }
        synchronized (outboundAliasLock) {
            Integer existing = outboundAliasByTopic.get(topic);
            if (existing != null) {
                return new OutboundAlias(rewriteWithAlias(message, "", existing), existing, false);
            }
            int allocated = allocateAlias(topic);
            if (allocated == 0) {
                return new OutboundAlias(message, 0, false);
            }
            return new OutboundAlias(rewriteWithAlias(message, topic, allocated), allocated, true);
        }
    }

    private int allocateAlias(String topic) {
        if (outboundAliasEntries.size() < outboundTopicAliasLimit) {
            int alias = nextFreeAlias();
            if (alias == 0) {
                return 0;
            }
            outboundAliasEntries.put(alias, new TopicAliasEntry(topic));
            outboundAliasByTopic.put(topic, alias);
            return alias;
        }
        java.util.Iterator<java.util.Map.Entry<Integer, TopicAliasEntry>> iterator =
                outboundAliasEntries.entrySet().iterator();
        while (iterator.hasNext()) {
            java.util.Map.Entry<Integer, TopicAliasEntry> candidate = iterator.next();
            if (candidate.getValue().pinCount == 0) {
                iterator.remove();
                outboundAliasByTopic.remove(candidate.getValue().topic);
                int alias = candidate.getKey();
                outboundAliasEntries.put(alias, new TopicAliasEntry(topic));
                outboundAliasByTopic.put(topic, alias);
                return alias;
            }
        }
        return 0;
    }

    private int nextFreeAlias() {
        for (int i = 0; i < outboundTopicAliasLimit; i++) {
            int candidate = nextOutboundAlias;
            nextOutboundAlias = candidate >= outboundTopicAliasLimit ? 1 : candidate + 1;
            if (!outboundAliasEntries.containsKey(candidate)) {
                return candidate;
            }
        }
        return 0;
    }

    private MqttPublishMessage rewriteWithAlias(MqttPublishMessage message, String topic, int alias) {
        MqttProperties properties = new MqttProperties();
        for (MqttProperties.MqttProperty<?> property : message.variableHeader().properties().listAll()) {
            if (property.propertyId() != MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()) {
                properties.add(property);
            }
        }
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.TOPIC_ALIAS.value(), alias));
        return new MqttPublishMessage(message.fixedHeader(),
                new MqttPublishVariableHeader(topic, message.variableHeader().packetId(), properties),
                message.payload().retainedDuplicate());
    }

    private void pinOutboundAlias(OutboundAlias alias, int packetId) {
        if (alias.alias() == 0) {
            return;
        }
        synchronized (outboundAliasLock) {
            TopicAliasEntry entry = outboundAliasEntries.get(alias.alias());
            if (entry != null) {
                entry.pinCount++;
                outboundAliasByPacketId.put(packetId, alias.alias());
            }
        }
    }

    /**
     * 解除 QoS1/2 报文对别名的固定
     *
     * @param packetId 报文标识
     */
    public void releaseOutboundAlias(int packetId) {
        synchronized (outboundAliasLock) {
            Integer alias = outboundAliasByPacketId.remove(packetId);
            if (alias == null) {
                return;
            }
            TopicAliasEntry entry = outboundAliasEntries.get(alias);
            if (entry != null && entry.pinCount > 0) {
                entry.pinCount--;
            }
        }
    }

    private static void releaseOriginalIfRewritten(MqttPublishMessage original, MqttPublishMessage outbound) {
        if (outbound != original) {
            // retainedDuplicate 与原消息共享 refCnt；MessageUtils.safeRelease 会按 refCnt 一次性全部释放，
            // 这里只释放原始报文持有的那一份，保留 outbound 的引用
            original.payload().release();
        }
    }

    private static void releaseCandidate(MqttPublishMessage original, MqttPublishMessage outbound) {
        if (outbound != original) {
            // 只释放改写副本持有的那一份引用，原消息仍保持可发送/可入队
            outbound.payload().release();
        }
    }
```

顶部 import：

```java
import io.netty.handler.codec.mqtt.MqttMessageType;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.util.MqttPacketSize;
```

`MqttConnection` 已有 `MqttMessageType` import；保留即可。

- [ ] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttConnectionOutboundAliasTest,MqttConnectionFlowControlTest test`
Expected: `Tests run: 6, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionOutboundAliasTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/channel/MqttConnectionFlowControlTest.java
git commit -m "feat(v5): 出站 Topic Alias 与 Maximum Packet Size"
```

---

### Task 14: 入站超大/畸形报文与 CONNACK 大小保护

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`（CONNACK 大小检查）
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/context/MqttReceiveContextTest.java`

- [ ] **Step 1: 写失败测试**

在 `MqttReceiveContextTest` 中追加：

```java
    @Test
    void tooLongFrameMapsToPacketTooLarge() {
        assertTrue(MqttReceiveContext.isTooLongFrame(new io.netty.handler.codec.TooLongFrameException("too large")));
        assertFalse(MqttReceiveContext.isTooLongFrame(new IllegalArgumentException("bad")));
        assertEquals((byte) 0x95, MqttReceiveContext.decodeFailureReason(
                new io.netty.handler.codec.TooLongFrameException("too large")));
        assertEquals((byte) 0x81, MqttReceiveContext.decodeFailureReason(
                new IllegalArgumentException("bad")));
    }

    @Test
    void v5SessionIsDetectedForProtocolDisconnect() {
        plus.jmqx.broker.mqtt.channel.MqttConnection connection =
                plus.jmqx.broker.mqtt.channel.MqttConnection.init(null, null);
        assertFalse(MqttReceiveContext.isV5(connection));

        connection.currentSession().setProtocolVersion(
                io.netty.handler.codec.mqtt.MqttVersion.MQTT_5.protocolLevel());
        assertTrue(MqttReceiveContext.isV5(connection));
    }
```

补充 import：

```java
import static org.junit.jupiter.api.Assertions.assertEquals;
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttReceiveContextTest test`
Expected: 编译失败，提示 `isTooLongFrame` / `decodeFailureReason` / `isV5` 不存在。

- [ ] **Step 3: 修改 `MqttReceiveContext`**

把 `apply` 中的 `.filter(mqttMessage -> mqttMessage.decoderResult().isSuccess())` 替换为：

```java
                .filter(mqttMessage -> handleDecoded(connection, mqttMessage))
```

在 `shouldRecordDisconnect` 之后加入：

```java
    /**
     * 处理解码结果；失败时按协议关闭连接
     *
     * @param connection 连接
     * @param message    入站消息
     * @return true 解码成功
     */
    static boolean handleDecoded(MqttConnection connection, MqttMessage message) {
        if (message.decoderResult().isSuccess()) {
            return true;
        }
        boolean tooLarge = isTooLongFrame(message.decoderResult().cause());
        MetricsManagerHolder.get().recordDroppedMessage(tooLarge ? "packet_too_large" : "malformed_packet");
        if (isV5(connection)) {
            connection.closeWithDisconnect(decodeFailureReason(message.decoderResult().cause()));
        } else {
            connection.close();
        }
        return false;
    }

    /**
     * 判断是否为超大报文
     *
     * @param cause 解码失败原因
     * @return 是否为 TooLongFrameException
     */
    static boolean isTooLongFrame(Throwable cause) {
        Throwable current = cause;
        while (current != null) {
            if (current instanceof TooLongFrameException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * 解码失败对应的 DISCONNECT reason code
     *
     * @param cause 解码失败原因
     * @return 0x95 或 0x81
     */
    static byte decodeFailureReason(Throwable cause) {
        return (byte) (isTooLongFrame(cause) ? 0x95 : 0x81);
    }

    /**
     * 连接是否已完成 v5 CONNECT
     *
     * @param connection 连接
     * @return 是否为 v5
     */
    static boolean isV5(MqttConnection connection) {
        MqttSession session = connection == null ? null : connection.currentSession();
        return session != null
                && session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel();
    }
```

顶部 import：

```java
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.mqtt.MqttVersion;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
```

- [ ] **Step 4: 在 `ConnectProcessor.ok` 中加入 CONNACK 大小检查**

在构建 `ack` 之后、`connection.write(ack, false)` 之前加入：

```java
        int clientMaximumPacketSize = connection.getClientMaximumPacketSize();
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel() && clientMaximumPacketSize > 0
                && MqttPacketSize.connAckSize(ack, mqttVersion) > clientMaximumPacketSize) {
            log.warn("CONNACK exceeds client Maximum Packet Size for [{}]: limit={}",
                    session.getClientId(), clientMaximumPacketSize);
            connection.close();
            return;
        }
```

顶部 import：

```java
import plus.jmqx.broker.mqtt.util.MqttPacketSize;
```

- [ ] **Step 5: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttReceiveContextTest,ConnectProcessorTest test`
Expected: `Tests run: 21, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`。

- [ ] **Step 6: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/context/MqttReceiveContextTest.java
git commit -m "feat(v5): 解码失败与 CONNACK 大小保护"
```

---

## B4 回归验收

### Task 15: 扩展 `RawMqttClient` 支持能力协商测试

**Files:**
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java`

- [ ] **Step 1: 新增 CONNECT 属性重载**

在现有 `connect(MqttVersion, String, String, boolean, long, WillSpec)` 之后加入：

```java
    public MqttConnAckMessage connect(MqttVersion version, String clientId, boolean cleanStart,
                                      long sessionExpirySeconds, WillSpec will,
                                      MqttProperties clientProperties) {
        open();
        sendConnect(version, clientId, null, cleanStart, sessionExpirySeconds, will, clientProperties);
        MqttConnAckMessage ack = awaitConnAck(Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("CONNACK timeout");
        }
        return ack;
    }
```

把现有 `sendConnect(...)` 改为委托：

```java
    public void sendConnect(MqttVersion version, String clientId, String username, boolean cleanStart,
                            long sessionExpirySeconds, WillSpec will) {
        sendConnect(version, clientId, username, cleanStart, sessionExpirySeconds, will, new MqttProperties());
    }

    public void sendConnect(MqttVersion version, String clientId, String username, boolean cleanStart,
                            long sessionExpirySeconds, WillSpec will, MqttProperties clientProperties) {
        MqttProperties properties = new MqttProperties();
        if (clientProperties != null) {
            for (MqttProperties.MqttProperty<?> property : clientProperties.listAll()) {
                properties.add(property);
            }
        }
        if (sessionExpirySeconds > 0) {
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(),
                    (int) sessionExpirySeconds));
        }
        // 其余 will/header/payload 构建保持不变
        MqttProperties willProperties = new MqttProperties();
        if (will != null) {
            willProperties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL.value(), (int) will.delaySeconds()));
            if (will.contentType() != null) {
                willProperties.add(new MqttProperties.StringProperty(
                        MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), will.contentType()));
            }
            if (will.userPropertyKey() != null) {
                willProperties.add(new MqttProperties.UserProperty(
                        will.userPropertyKey(), will.userPropertyValue()));
            }
        }
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                version.protocolName(), version.protocolLevel(),
                username != null, false,
                will != null && will.retain(),
                will == null ? 0 : will.qos().value(),
                will != null, cleanStart, 60, properties);
        MqttConnectPayload payload = new MqttConnectPayload(
                clientId == null ? "" : clientId,
                willProperties,
                will == null ? null : will.topic(),
                will == null ? null : will.payload().getBytes(StandardCharsets.UTF_8),
                username, null);
        MqttFixedHeader fixed = new MqttFixedHeader(
                MqttMessageType.CONNECT, false, MqttQoS.AT_MOST_ONCE, false, 10);
        writeAndFlush(new io.netty.handler.codec.mqtt.MqttConnectMessage(fixed, header, payload));
    }
```

- [ ] **Step 2: 新增 PUBLISH 属性重载与 SUBACK 返回**

把 `publish(String, String, MqttQoS)` 改为委托：

```java
    public int publish(String topic, String payload, MqttQoS qos) {
        return publish(topic, payload.getBytes(StandardCharsets.UTF_8), qos, MqttProperties.NO_PROPERTIES);
    }

    public int publish(String topic, byte[] payload, MqttQoS qos, MqttProperties properties) {
        int messageId = qos == MqttQoS.AT_MOST_ONCE ? 0 : nextPacketId();
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, false, 0);
        MqttPublishVariableHeader header = new MqttPublishVariableHeader(topic, messageId, properties);
        writeAndFlush(new MqttPublishMessage(fixed, header, Unpooled.wrappedBuffer(payload)));
        return messageId;
    }
```

把 `subscribe` 改为委托并新增返回 SUBACK 的方法：

```java
    public void subscribe(String topic, MqttQoS qos) {
        subscribeAndAwait(topic, qos);
    }

    public MqttSubAckMessage subscribeAndAwait(String topic, MqttQoS qos) {
        int messageId = nextPacketId();
        MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
                .messageId(messageId)
                .addSubscription(qos, topic)
                .build();
        writeAndFlush(subscribe);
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
        return ack;
    }
```

- [ ] **Step 3: 暴露消息等待与原始写入**

在 `awaitPublish(String, Duration)` 之后加入：

```java
    public MqttMessage awaitMessage(Predicate<MqttMessage> predicate, Duration timeout) {
        return awaitMessageInternal(predicate, timeout);
    }

    public MqttPublishMessage awaitPublishPayload(String payload, Duration timeout) {
        return (MqttPublishMessage) awaitMessageInternal(
                msg -> msg instanceof MqttPublishMessage publish
                        && payload.equals(new String(readBytes(publish), StandardCharsets.UTF_8)),
                timeout);
    }

    private static byte[] readBytes(MqttPublishMessage message) {
        byte[] bytes = new byte[message.payload().readableBytes()];
        message.payload().getBytes(message.payload().readerIndex(), bytes);
        return bytes;
    }

    public void write(MqttMessage message) {
        writeAndFlush(message);
    }
```

把现有私有 `awaitMessage` 重命名为 `awaitMessageInternal`，并更新所有内部调用（`awaitConnAck` / `ping` / `awaitPubAck` / `awaitPublish` / `subscribeAndAwait`）为新名字。

- [ ] **Step 4: 编译验证**

Run: `mvn -pl jmqx-broker -DskipTests test-compile`
Expected: `BUILD SUCCESS`。

- [ ] **Step 5: 提交**

```bash
git add jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java
git commit -m "test(v5): 扩展 RawMqttClient 能力协商测试支持"
```

---

### Task 16: 网络测试闭环

**Files:**
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5CapabilityFlowControlTest.java`

- [ ] **Step 1: 写网络测试**

```java
package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.support.RawMqttClient;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.UUID;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.MAXIMUM_QOS;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(60)
class Mqtt5CapabilityFlowControlTest {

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
        config.getClusterConfig().setNamespace("jmqx-v5-caps-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        return ((MqttProperties.IntegerProperty) properties.getProperty(type.value())).value();
    }

    private static int awaitDisconnectReason(RawMqttClient client) {
        MqttMessage message = client.awaitMessage(
                m -> m.fixedHeader().messageType() == MqttMessageType.DISCONNECT, TIMEOUT);
        assertNotNull(message);
        return ((MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader())
                .reasonCode() & 0xFF;
    }

    @Test
    void connAckAdvertisesConfiguredCapabilities() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setReceiveMaximum(10);
        config.setMaximumQos(1);
        config.setTopicAliasMaximum(4);
        config.setServerKeepAliveSeconds(30L);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "caps-connack", true, 0, null);
            MqttProperties properties = ack.variableHeader().properties();
            assertEquals(1, intProperty(properties, MAXIMUM_QOS));
            assertEquals(10, intProperty(properties, RECEIVE_MAXIMUM));
            assertEquals(4, intProperty(properties, TOPIC_ALIAS_MAXIMUM));
            assertEquals(30, intProperty(properties, SERVER_KEEP_ALIVE));
            assertEquals(4194304, intProperty(properties, MAXIMUM_PACKET_SIZE));

            ReceiveContext<?> context = NamespaceContextHolder.get(
                    config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode()).getContext();
            MqttSession session = context.getSessionRegistry().get("caps-connack");
            assertEquals(30L, session.getKeepalive());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void v3ConnAckHasNoCapabilities() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_3_1_1, "caps-v3", true, 0, null);
            assertTrue(ack.variableHeader().properties() == null
                    || ack.variableHeader().properties().listAll().isEmpty());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void inboundReceiveMaximumExceededDisconnects() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setReceiveMaximum(1);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "caps-receive", true, 0, null);
            client.publish("r/one", "one", MqttQoS.EXACTLY_ONCE);
            client.publish("r/two", "two", MqttQoS.EXACTLY_ONCE);
            assertEquals(0x93, awaitDisconnectReason(client));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void inboundTopicAliasRoutesAndInvalidAliasDisconnects() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setTopicAliasMaximum(4);
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            subscriber.connect(MqttVersion.MQTT_5, "caps-sub", true, 0, null);
            subscriber.subscribe("alias/topic", MqttQoS.AT_MOST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "caps-pub", true, 0, null);

            MqttProperties aliasOne = new MqttProperties();
            aliasOne.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), 1));
            publisher.publish("alias/topic", "first", MqttQoS.AT_MOST_ONCE, aliasOne);
            publisher.publish("", "second", MqttQoS.AT_MOST_ONCE, aliasOne);

            MqttPublishMessage first = subscriber.awaitPublish("alias/topic", TIMEOUT);
            MqttPublishMessage second = subscriber.awaitPublish("alias/topic", TIMEOUT);
            try {
                assertNotNull(first);
                assertNotNull(second);
                assertEquals("first", new String(readBytes(first)));
                assertEquals("second", new String(readBytes(second)));
            } finally {
                if (first != null) {
                    io.netty.util.ReferenceCountUtil.release(first);
                }
                if (second != null) {
                    io.netty.util.ReferenceCountUtil.release(second);
                }
            }

            MqttProperties invalid = new MqttProperties();
            invalid.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS.value(), 5));
            publisher.publish("alias/topic", "bad", MqttQoS.AT_MOST_ONCE, invalid);
            assertEquals(0x94, awaitDisconnectReason(publisher));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void outboundTopicAliasIsUsedForSecondMessage() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttProperties clientCaps = new MqttProperties();
            clientCaps.add(new MqttProperties.IntegerProperty(TOPIC_ALIAS_MAXIMUM.value(), 4));
            subscriber.connect(MqttVersion.MQTT_5, "caps-out-sub", true, 0, null, clientCaps);
            subscriber.subscribe("out/alias", MqttQoS.AT_MOST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "caps-out-pub", true, 0, null);

            publisher.publish("out/alias", "one", MqttQoS.AT_MOST_ONCE);
            publisher.publish("out/alias", "two", MqttQoS.AT_MOST_ONCE);

            MqttPublishMessage first = subscriber.awaitPublishPayload("one", TIMEOUT);
            MqttPublishMessage second = subscriber.awaitPublishPayload("two", TIMEOUT);
            try {
                assertNotNull(first);
                assertNotNull(second);
                assertEquals("out/alias", first.variableHeader().topicName());
                assertEquals("", second.variableHeader().topicName());
                assertEquals(1, intProperty(first.variableHeader().properties(), TOPIC_ALIAS));
                assertEquals(1, intProperty(second.variableHeader().properties(), TOPIC_ALIAS));
            } finally {
                if (first != null) {
                    io.netty.util.ReferenceCountUtil.release(first);
                }
                if (second != null) {
                    io.netty.util.ReferenceCountUtil.release(second);
                }
            }
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void maximumQosRejectsHigherPublish() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setMaximumQos(1);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "caps-qos", true, 0, null);
            client.publish("qos/topic", "qos2", MqttQoS.EXACTLY_ONCE);
            assertEquals(0x9B, awaitDisconnectReason(client));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void subAckDowngradesToMaximumQos() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setMaximumQos(1);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "caps-suback", true, 0, null);
            MqttSubAckMessage ack = client.subscribeAndAwait("suback/topic", MqttQoS.EXACTLY_ONCE);
            assertEquals(1, (int) ack.payload().grantedQoSLevels().get(0));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void packetLargerThanServerMaximumDisconnects() throws Exception {
        MqttConfiguration config = config(randomPort());
        config.setMessageMaxSize(64);
        Bootstrap broker = start(config);
        try (RawMqttClient client = new RawMqttClient(config.getPort())) {
            client.connect(MqttVersion.MQTT_5, "caps-large", true, 0, null);
            client.publish("large/topic", new byte[200], MqttQoS.AT_MOST_ONCE, MqttProperties.NO_PROPERTIES);
            assertEquals(0x95, awaitDisconnectReason(client));
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void outboundMaximumPacketSizeDropsLargeMessages() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap broker = start(config);
        try (RawMqttClient subscriber = new RawMqttClient(config.getPort());
             RawMqttClient publisher = new RawMqttClient(config.getPort())) {
            MqttProperties clientCaps = new MqttProperties();
            clientCaps.add(new MqttProperties.IntegerProperty(MAXIMUM_PACKET_SIZE.value(), 64));
            subscriber.connect(MqttVersion.MQTT_5, "caps-out-max", true, 0, null, clientCaps);
            subscriber.subscribe("max/topic", MqttQoS.AT_MOST_ONCE);
            publisher.connect(MqttVersion.MQTT_5, "caps-out-pub2", true, 0, null);

            publisher.publish("max/topic", new byte[200], MqttQoS.AT_MOST_ONCE, MqttProperties.NO_PROPERTIES);
            publisher.publish("max/topic", "small", MqttQoS.AT_MOST_ONCE);

            MqttPublishMessage received = subscriber.awaitPublish("max/topic", TIMEOUT);
            try {
                assertNotNull(received);
                assertEquals("small", new String(readBytes(received)));
            } finally {
                if (received != null) {
                    io.netty.util.ReferenceCountUtil.release(received);
                }
            }
        } finally {
            broker.shutdown();
        }
    }

    private static byte[] readBytes(MqttPublishMessage message) {
        byte[] bytes = new byte[message.payload().readableBytes()];
        message.payload().getBytes(message.payload().readerIndex(), bytes);
        return bytes;
    }
}
```

- [ ] **Step 2: 运行网络测试**

Run: `mvn -pl jmqx-broker -Dtest=Mqtt5CapabilityFlowControlTest -Djmqx.network.tests=true test`
Expected: 全部通过，`BUILD SUCCESS`。

- [ ] **Step 3: 提交**

```bash
git add jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5CapabilityFlowControlTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java
git commit -m "test(v5): 能力协商与流控网络闭环"
```

---

### Task 17: 全量回归、基准与文档同步

**Files:**
- Modify: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`（Phase B 状态）
- Modify: `docs/superpowers/specs/2026-12-03-jmqx-mqtt5-phase-b-capabilities-flow-control-design.md`（验收勾选）

- [ ] **Step 1: 运行 broker 单元测试**

Run: `mvn -pl jmqx-broker test`
Expected: `Tests run: ... Failures: 0, Errors: 0`，`BUILD SUCCESS`。

- [ ] **Step 2: 运行网络测试**

Run: `mvn -pl jmqx-broker -Djmqx.network.tests=true test`
Expected: 全部通过，`BUILD SUCCESS`。

- [ ] **Step 3: 运行 Bootstrap 集成测试**

Run: `mvn -pl jmqx-broker -Djmqx.integration.tests=true test`
Expected: 全部通过，`BUILD SUCCESS`。

- [ ] **Step 4: 运行 client IT**

Run: `mvn -pl jmqx-client -am -Djmqx.integration.tests=true test`
Expected: 全部通过，`BUILD SUCCESS`。

- [ ] **Step 5: 运行吞吐基准**

Run: `mvn -pl jmqx-broker -Djmqx.benchmark.tests=true -Dtest=MqttLoadBenchmarkTest test`
Expected: 记录 `MqttLoadBenchmarkTest` 输出的 throughput；与 Phase B 前基线对比，HEAD ≥ 90% 基线。把数值写入设计文档 §11.3。

- [ ] **Step 6: 更新文档**

在 `docs/superpowers/specs/2026-12-03-jmqx-mqtt5-phase-b-capabilities-flow-control-design.md` 的验收清单中勾选：

```markdown
- [x] CONNACK 能力集正确；
- [x] 双向 Receive Maximum 有测试闭环；
- [x] 双向 Topic Alias 有测试闭环；
- [x] Maximum Packet Size / Maximum QoS 有测试闭环；
- [x] Server Keep Alive 有测试闭环；
- [x] v3 兼容性测试通过。
```

在路线图 Phase B 小节标题后追加：

```markdown
- 状态：已完成（2026-12-03）
- 验收：broker 单元/网络/IT 全绿；`MqttLoadBenchmarkTest` ≥90% Phase B 前基线
```

- [ ] **Step 7: 提交**

```bash
git add docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md \
        docs/superpowers/specs/2026-12-03-jmqx-mqtt5-phase-b-capabilities-flow-control-design.md
git commit -m "docs(v5): Phase B 能力协商与流控验收完成"
```

---

## 自审记录

- **Spec coverage:** B1 覆盖 §3/§4/§8；B2 覆盖 §5/§6；B3 覆盖 §5.1/§7；B4 覆盖 §11。
- **Placeholder scan:** 所有代码步骤包含完整类/方法；所有测试步骤包含断言；命令均带预期输出。
- **Type consistency:** `ServerCapabilities`、`PublishResult`、`MqttConnection.InboundPublish`、`OutboundAlias`、`MqttSession.onOutboundAck(int, MqttConnection)`、`sendPublish` 命名在任务间保持一致。
- **已知设计细化:** 入站配额使用 `(maximum, packetId)` 以精确配对 ACK；`MqttSession.sendPublish` 在内部排队时返回 `SUBMITTED`（所有权已转移），`NOT_SENT` 仅由连接层返回给会话。
