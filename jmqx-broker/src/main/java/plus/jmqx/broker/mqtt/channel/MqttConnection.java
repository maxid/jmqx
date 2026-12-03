package plus.jmqx.broker.mqtt.channel;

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
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.retry.Ack;
import plus.jmqx.broker.mqtt.retry.RetryAck;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;

import java.lang.reflect.Constructor;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
    /** 入站 QoS1/2 在途配额计数 */
    @Getter(AccessLevel.NONE)
    private final AtomicInteger    inboundInflight = new AtomicInteger();
    /** 持有入站配额的报文标识，保证 ACK 释放精确配对 */
    @Getter(AccessLevel.NONE)
    private final Set<Integer>     inboundQuotaPacketIds = ConcurrentHashMap.newKeySet();
    /** 入站 Topic Alias 表：alias -> topic */
    @Getter(AccessLevel.NONE)
    private final Map<Integer, String> inboundTopicAliases = new ConcurrentHashMap<>();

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
     *     <li>发生重写时，返回消息与原消息共享同一 payload 引用计数（{@code retainedDuplicate}），
     *     调用方必须只释放原消息持有的那一份引用（{@code payload().release()}），
     *     不得对原消息使用 {@link MessageUtils#safeRelease(MqttMessage)}，否则会把共享
     *     引用一次性释放导致生效消息失效。</li>
     *     <li>无别名（原样返回）或解析失败时，调用方仍按原约定持有并释放原消息。</li>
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
                message.payload().retainedDuplicate());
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
     * 离线补发专用写
     * <p>
     * 首包未提交时撤销刚注册的重试并释放重试副本，消息所有权交回调用方回填，
     * 避免补发失败后既有离线队列又有在途重试造成重复投递。
     *
     * @param mqttMessage 消息
     * @param retry       是否注册重试
     * @return true 首包已提交到连接；false 未提交（原消息已释放）
     */
    public boolean tryWrite(MqttMessage mqttMessage, boolean retry) {
        return write(mqttMessage, retry, true, null);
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
     * 出站 PUBLISH 入口（B2：绑定校验、QoS0 直发、QoS>0 注册重试）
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
            MqttMessage retryReply = getReplyMqttMessage(message);
            reply = retryReply;
            MqttSession owner = current;
            ack = new RetryAck(current.generateId(MqttMessageType.PUBLISH, packetId),
                    5, 5, () -> submit(retryReply), timeAckManager,
                    () -> MessageUtils.safeRelease(retryReply),
                    () -> owner.onOutboundRetryExhausted(packetId, this));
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

}
