package plus.jmqx.broker.mqtt.channel;

import io.netty.channel.EventLoop;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthState;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.retry.Ack;
import plus.jmqx.broker.mqtt.retry.RetryAck;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import plus.jmqx.broker.mqtt.util.MqttPacketSize;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;

import java.lang.reflect.Constructor;
import java.time.Duration;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
    private volatile MqttDisconnectInfo disconnectInfo;
    private final AtomicBoolean    connectReserved = new AtomicBoolean(false);

    /** 连接级增强认证状态；null 表示未使用增强认证 */
    @Getter(AccessLevel.NONE)
    private final AtomicReference<EnhancedAuthState> enhancedAuthState = new AtomicReference<>();

    /** 客户端声明的最大报文长度，用于约束服务端发往客户端的 PUBLISH（0=未声明/不限制） */
    private volatile int           clientMaximumPacketSize;
    /** 客户端声明的 Receive Maximum，作为服务端发往客户端的在途配额 */
    private volatile int           clientReceiveMaximum = ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM;
    /** 服务端接收客户端 PUBLISH 的入站在途配额 */
    private volatile int           inboundReceiveMaximum = ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM;
    /** 服务端入站 Topic Alias 上限 */
    private volatile int           inboundTopicAliasLimit;
    /** 协商后的服务端到客户端 Topic Alias 上限 */
    private volatile int           outboundTopicAliasLimit;
    /** 服务端最大 QoS */
    private volatile int           maximumQos = ServerCapabilities.DEFAULT_MAXIMUM_QOS;
    /** 客户端 Request Problem Information，默认 true */
    private volatile boolean       requestProblemInformation = true;
    /** 客户端 Request Response Information，默认 false */
    private volatile boolean       requestResponseInformation;
    /** 入站 QoS1/2 在途配额计数 */
    @Getter(AccessLevel.NONE)
    private final AtomicInteger    inboundInflight = new AtomicInteger();
    /** 持有入站配额的报文标识，保证 ACK 释放精确配对 */
    @Getter(AccessLevel.NONE)
    private final Set<Integer>     inboundQuotaPacketIds = ConcurrentHashMap.newKeySet();
    /** 入站 Topic Alias 表：alias -> topic */
    @Getter(AccessLevel.NONE)
    private final Map<Integer, String> inboundTopicAliases = new ConcurrentHashMap<>();

    /** 出站 Topic Alias 表锁 */
    @Getter(AccessLevel.NONE)
    private final Object outboundAliasLock = new Object();
    /** 出站 alias -> topic 映射（access-order，用于 LRU 淘汰） */
    @Getter(AccessLevel.NONE)
    private final LinkedHashMap<Integer, TopicAliasEntry> outboundAliasEntries =
            new LinkedHashMap<>(16, 0.75f, true);
    /** 出站 topic -> alias 反查 */
    @Getter(AccessLevel.NONE)
    private final Map<String, Integer> outboundAliasByTopic = new HashMap<>();
    /** QoS1/2 在途报文 -> 固定中的 alias */
    @Getter(AccessLevel.NONE)
    private final Map<Integer, Integer> outboundAliasByPacketId = new HashMap<>();
    /** 下一个待分配 alias 游标 */
    @Getter(AccessLevel.NONE)
    private int nextOutboundAlias = 1;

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
        if (connection != null) {
            connection.onDispose(mqttConnection::clearEnhancedAuth);
        }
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
     * 当前增强认证状态
     *
     * @return 状态；未使用增强认证返回 null
     */
    public EnhancedAuthState getEnhancedAuthState() {
        return enhancedAuthState.get();
    }

    /**
     * 设置增强认证状态
     *
     * @param state 状态
     */
    public void setEnhancedAuthState(EnhancedAuthState state) {
        this.enhancedAuthState.set(state);
    }

    /**
     * 关闭连接时清理增强认证会话与超时任务。
     * <p>使用 getAndSet 保证并发/重复调用时状态只被取出一次。正常路径在连接 EventLoop
     * 上关闭；连接销毁路径从其他线程调用时投递回 EventLoop，EventLoop 已终止则回退到
     * 当前线程执行。</p>
     * <p>仅在当前状态等于期望值时才清理的条件语义，见
     * {@link #clearEnhancedAuth(EnhancedAuthState)}。</p>
     */
    public void clearEnhancedAuth() {
        EnhancedAuthState state = this.enhancedAuthState.getAndSet(null);
        if (state != null) {
            closeEnhancedAuthState(state);
        }
    }

    /**
     * 条件清理增强认证状态：仅当当前状态仍是 {@code expected} 时原子摘除并关闭。
     * <p>用于失败路径，避免“判等后无条件 clear”把并发安装的新状态一并清掉。
     * CAS 失败表示状态已被替换或已清理，由调用方决定是否单独关闭旧状态。</p>
     *
     * @param expected 期望的当前状态
     * @return true 表示本调用摘除并关闭了状态；false 表示状态已变化
     */
    public boolean clearEnhancedAuth(EnhancedAuthState expected) {
        if (expected == null || !enhancedAuthState.compareAndSet(expected, null)) {
            return false;
        }
        closeEnhancedAuthState(expected);
        return true;
    }

    private void closeEnhancedAuthState(EnhancedAuthState state) {
        EventLoop eventLoop = connection == null || connection.channel() == null
                ? null : connection.channel().eventLoop();
        closeEnhancedAuthOnLoop(state, eventLoop);
    }

    /**
     * 在连接 EventLoop 上关闭增强认证状态；无法投递时回退到当前线程。
     *
     * @param state     待关闭状态
     * @param eventLoop 连接 EventLoop，可空
     */
    static void closeEnhancedAuthOnLoop(EnhancedAuthState state, EventLoop eventLoop) {
        if (eventLoop == null || eventLoop.inEventLoop()) {
            state.closeSession();
            return;
        }
        try {
            eventLoop.execute(state::closeSession);
        } catch (RejectedExecutionException e) {
            // EventLoop 已终止：仍需在当前线程释放，Provider close 必须幂等
            state.closeSession();
        }
    }

    /**
     * 连接标识哈希（解绑会话后仍可用）
     *
     * @return 哈希
     */
    public int idHash() {
        if (connection != null && connection.channel() != null) {
            return connection.channel().hashCode();
        }
        return System.identityHashCode(this);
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
     * 原子预留本连接的唯一一次 CONNECT 处理权
     *
     * @return true 预留成功；false 本连接已处理过 CONNECT
     */
    public boolean tryReserveConnect() {
        return connectReserved.compareAndSet(false, true);
    }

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

    /**
     * 提前记录客户端 Maximum Packet Size，供 CONNECT 完成前的 AUTH/CONNACK 使用。
     *
     * @param clientMaximumPacketSize 客户端声明上限；0 表示未声明
     */
    public void setClientMaximumPacketSize(int clientMaximumPacketSize) {
        this.clientMaximumPacketSize = Math.max(0, clientMaximumPacketSize);
    }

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
     * <p>
     * 所有权约定：
     * <ul>
     *     <li>发生重写时，返回消息通过 {@code duplicate()} 与原消息共享同一 payload 引用计数，
     *    不额外获取引用（refCnt 保持不变）。入站框架在 {@code onNext} 返回后释放原消息；
     *    在此之前 {@code MessageProxy.HeadIntercept} 会同步 retain 生效消息，保证其跨线程存活，
     *    随后由 dispatcher 释放该 retain。调用方不得再释放原消息。</li>
     *     <li>无别名（原样返回）或解析失败时，调用方同样不得释放原消息，由入站框架统一回收。</li>
     * </ul>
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
                    ? new InboundPublish(message, MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue())
                    : new InboundPublish(message, (byte) 0);
        }
        if (alias < 1 || alias > inboundTopicAliasLimit) {
            return new InboundPublish(message, MqttReasonCodes.Disconnect.TOPIC_ALIAS_INVALID.byteValue());
        }
        if (topicEmpty) {
            topic = inboundTopicAliases.get(alias);
            if (topic == null) {
                return new InboundPublish(message, MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue());
            }
        } else {
            inboundTopicAliases.put(alias, topic);
        }
        MqttPublishMessage rewritten = new MqttPublishMessage(message.fixedHeader(),
                new MqttPublishVariableHeader(topic, header.packetId(),
                        copyWithoutTopicAlias(header.properties())),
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

    /**
     * 协议错误关闭：v5 先发 DISCONNECT 再关闭，v3 直接关闭
     *
     * @param reasonCode DISCONNECT reason code
     */
    public void closeWithDisconnect(byte reasonCode) {
        closeWithDisconnect(reasonCode, MqttProperties.NO_PROPERTIES);
    }

    /**
     * 协议错误关闭，携带 DISCONNECT 属性
     *
     * @param reasonCode DISCONNECT reason code
     * @param properties DISCONNECT 属性
     */
    public void closeWithDisconnect(byte reasonCode, MqttProperties properties) {
        if (isV5()) {
            writeAndClose(MqttMessageBuilder.disconnectMessage(reasonCode, properties));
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

    /**
     * 记录 DISCONNECT 报文意图（入站事件循环同步调用）
     *
     * @param info DISCONNECT 意图
     */
    public void recordDisconnect(MqttDisconnectInfo info) {
        this.disconnectInfo = info;
    }

    /**
     * 解绑会话引用（接管/销毁时调用，阻止旧连接继续分发到共享会话）
     */
    public void detachSession() {
        this.session = null;
    }

    /**
     * 是否为当前有效连接
     * <p>
     * 同时校验双向绑定：会话当前绑定的连接必须是本连接，避免了同一会话重新
     * attach 到新连接后旧连接仍被判定为当前连接。
     *
     * @param session 会话
     * @return 是否有效
     */
    public boolean isCurrent(MqttSession session) {
        return session != null && !superseded && this.session == session
                && session.getMqttConnection() == this;
    }

    /**
     * 写入消息
     * <p>
     * 普通写入口：首包提交失败时仍保留已注册的重试，避免在线 QoS&gt;0 消息在短暂背压下丢失。
     *
     * @param mqttMessage 消息
     * @param retry       是否注册重试
     * @return true 首包已提交到连接；false 未提交（原消息已释放，重试可能仍保留）
     */
    public boolean write(MqttMessage mqttMessage, boolean retry) {
        return write(mqttMessage, retry, false, null);
    }

    /**
     * 写入消息，并注册重试耗尽回调
     *
     * @param mqttMessage       消息
     * @param retry             是否注册重试
     * @param onRetryExhausted  重试耗尽时回调（可空）
     * @return true 首包已提交到连接；false 未提交
     */
    public boolean write(MqttMessage mqttMessage, boolean retry, Runnable onRetryExhausted) {
        return write(mqttMessage, retry, false, onRetryExhausted);
    }

    /**
     * 写入实现
     * <p>
     * 入口守卫同时校验会话引用、接管标记与双向绑定：{@code superseded} 表示连接已被
     * takeover/cleanStart 取代，{@code current.getMqttConnection() != this} 表示共享会话
     * 已重新 attach 到新连接，两种情况都必须拒绝写入并释放消息。
     *
     * @param mqttMessage         消息
     * @param retry               是否注册重试
     * @param cancelRetryOnFailure 首包未提交时是否撤销重试
     * @param onRetryExhausted    重试耗尽时回调（可空）
     * @return true 首包已提交到连接；false 未提交
     */
    private boolean write(MqttMessage mqttMessage, boolean retry,
                          boolean cancelRetryOnFailure, Runnable onRetryExhausted) {
        MqttSession current = this.session;
        if (current == null || superseded || current.getMqttConnection() != this) {
            MessageUtils.safeRelease(mqttMessage);
            return false;
        }
        if (Boolean.TRUE.equals(current.getIsCluster()) && !current.active()) {
            MessageUtils.safeRelease(mqttMessage);
            return false;
        }
        mqttMessage = constrainOutbound(mqttMessage);
        if (mqttMessage == null) {
            close();
            return false;
        }
        if (!retry) {
            return writeMono(mqttMessage);
        }
        MqttMessage reply = getReplyMqttMessage(mqttMessage);
        Ack ack = new RetryAck(current.generateId(reply.fixedHeader().messageType(), getMessageId(reply)),
                5, 5, () -> submit(reply), timeAckManager,
                () -> MessageUtils.safeRelease(reply), onRetryExhausted);
        ack.start();
        boolean submitted = submit(mqttMessage);
        if (!submitted) {
            if (cancelRetryOnFailure) {
                ack.stop();
                MessageUtils.safeRelease(reply);
            }
            MessageUtils.safeRelease(mqttMessage);
        }
        return submitted;
    }

    /**
     * 出站 PUBLISH 统一入口
     * <p>
     * 先应用 Topic Alias，再按客户端 Maximum Packet Size 检查；QoS&gt;0 注册重试并固定别名。
     * <p>
     * 别名分配、报文改写与首包提交必须在同一把锁内完成：QoS0 发送会在发布线程池中
     * 并发执行，若在首帧（完整 topic + alias）写入前释放锁，其他线程可能复用客户端
     * 尚未学到的别名，或在分配与写入之间驱逐/重绑该别名，造成两端别名表不一致。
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

        synchronized (outboundAliasLock) {
            // 持锁后重新校验，避免等待锁期间连接被接管或会话重新绑定
            current = this.session;
            if (current == null || superseded || current.getMqttConnection() != this) {
                MessageUtils.safeRelease(message);
                return PublishResult.NOT_OWNER;
            }
            if (Boolean.TRUE.equals(current.getIsCluster()) && !current.active()) {
                MessageUtils.safeRelease(message);
                return PublishResult.NOT_OWNER;
            }
            return sendPublishLocked(current, message);
        }
    }

    /**
     * 出站 PUBLISH 实现（调用方必须持有 {@link #outboundAliasLock}）
     *
     * @param current 已校验的会话
     * @param message 发布消息
     * @return 发送结果
     */
    private PublishResult sendPublishLocked(MqttSession current, MqttPublishMessage message) {
        String originalTopic = message.variableHeader().topicName();
        int packetId = message.variableHeader().packetId();

        OutboundAlias alias = applyOutboundAlias(current, message);
        MqttPublishMessage outbound = alias.message();
        if (clientMaximumPacketSize > 0) {
            int size;
            try {
                size = MqttPacketSize.publishSize(outbound, current.getProtocolVersion());
            } catch (RuntimeException e) {
                log.warn("cannot compute PUBLISH size for [{}], drop packetId={}, topic={}: {}",
                        current.getClientId(), packetId, originalTopic, e.getMessage());
                MetricsManagerHolder.get().recordDroppedMessage("outbound_packet_too_large");
                rollbackAlias(alias);
                releaseCandidate(message, outbound);
                MessageUtils.safeRelease(message);
                return PublishResult.TOO_LARGE;
            }
            if (size > clientMaximumPacketSize) {
                log.warn("outbound PUBLISH too large for [{}]: size={}, limit={}, packetId={}, topic={}",
                        current.getClientId(), size, clientMaximumPacketSize, packetId, originalTopic);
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

        pinOutboundAlias(alias, packetId);
        MqttMessage reply = null;
        Ack ack = null;
        if (timeAckManager != null) {
            reply = getReplyMqttMessage(outbound);
            long generation = current.getGeneration();
            MqttSession owner = current;
            MqttMessage retryCopy = reply;
            // 重试副本由 TimeAckManager 定时线程直接 submit，不经过 outboundAliasLock；
            // QoS>0 别名在 ACK 前一直 pin，重试期间不会被驱逐或重绑，因此无需加锁。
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

    private OutboundAlias applyOutboundAlias(MqttSession current, MqttPublishMessage message) {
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
                // access-order 访问，复用即刷新 LRU，避免热点 topic 被优先淘汰
                outboundAliasEntries.get(existing);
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
        Iterator<Map.Entry<Integer, TopicAliasEntry>> iterator =
                outboundAliasEntries.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Integer, TopicAliasEntry> candidate = iterator.next();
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

    private MqttMessage constrainOutbound(MqttMessage message) {
        if (clientMaximumPacketSize <= 0) {
            return message;
        }
        byte protocolVersion = this.session != null && this.session.getProtocolVersion() != 0
                ? this.session.getProtocolVersion() : MqttVersion.MQTT_5.protocolLevel();
        MqttMessage outbound = MqttMessageBuilder.withoutDiagnosticProperties(message);
        try {
            if (MqttPacketSize.messageSize(outbound, protocolVersion) <= clientMaximumPacketSize) {
                return outbound;
            }
        } catch (RuntimeException e) {
            log.warn("cannot compute outbound MQTT packet size, close connection: {}", e.toString());
        }
        MetricsManagerHolder.get().recordDroppedMessage("outbound_packet_too_large");
        MessageUtils.safeRelease(outbound);
        if (outbound != message) {
            MessageUtils.safeRelease(message);
        }
        return null;
    }

    /**
     * 立即写出消息（用于 DISCONNECT 0x8E 等控制报文）
     *
     * @param mqttMessage 消息
     */
    public void writeAndFlush(MqttMessage mqttMessage) {
        mqttMessage = constrainOutbound(mqttMessage);
        if (mqttMessage == null) {
            close();
            return;
        }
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
        mqttMessage = constrainOutbound(mqttMessage);
        if (mqttMessage == null) {
            close();
            return;
        }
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
     * 取消延迟关闭任务
     */
    public void cancelDelayClose() {
        Disposable close = closeDisposable;
        if (close != null && !close.isDisposed()) {
            close.dispose();
        }
    }

    /**
     * 关闭连接
     */
    public void close() {
        clearEnhancedAuth();
        cancelDelayClose();
        inboundInflight.set(0);
        inboundQuotaPacketIds.clear();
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

    /**
     * 拦截式提交：仅提交到可写的活跃连接，失败不释放消息
     *
     * @param mqttMessage 消息
     * @return true 已提交；false 未提交（所有权仍在调用方）
     */
    private boolean submit(MqttMessage mqttMessage) {
        if (connection == null) {
            return false;
        }
        if (connection.channel().isActive() && connection.channel().isWritable()) {
            connection.outbound().sendObject(Mono.just(mqttMessage)).then().subscribe();
            return true;
        }
        return false;
    }

    /**
     * 提交并转移所有权：未提交时释放消息
     *
     * @param mqttMessage 消息
     * @return true 已提交；false 未提交（消息已释放）
     */
    private boolean writeMono(MqttMessage mqttMessage) {
        boolean submitted = submit(mqttMessage);
        if (!submitted) {
            MessageUtils.safeRelease(mqttMessage);
        }
        return submitted;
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

}
