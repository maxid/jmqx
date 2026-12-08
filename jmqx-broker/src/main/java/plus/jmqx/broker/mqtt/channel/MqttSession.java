package plus.jmqx.broker.mqtt.channel;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.PublishProperties;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.ConnectRequest;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.core.Disposable;
import reactor.netty.Connection;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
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

    /**
     * Will 计划发布时刻（epoch millis），0 表示无待发布 Will
     */
    private volatile long           willAt;

    /**
     * 连接标识哈希快照，解绑连接后仍保持稳定，用于重试键生成
     */
    private volatile int            connectionId;

    /**
     * 当前绑定连接是否已计入连接数指标（成功递增后置位，递减后清零）
     * <p>
     * 语义为“尚欠一次 metric 递减”。{@code detach}、{@code takeover}、{@code destroy} 三处递减
     * 都在 {@link #clearConnectionState()} 之后读取该字段，因此禁止在本方法、
     * {@code destroyInternal} 或其它解绑逻辑中清零，否则会漏掉一次递减。
     */
    private volatile boolean        connectionCounted;

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    private transient final Map<String, Subscription> subscriptions = new ConcurrentHashMap<>();

    @JsonIgnore
    private volatile Boolean        isCluster = false;

    @JsonIgnore
    private transient volatile AtomicInteger atomicInteger;

    @JsonIgnore
    private transient volatile Map<Integer, Qos2CacheEntry> qos2MsgCache;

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
     * 出站流控状态锁
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private transient final Object outboundLock = new Object();

    /**
     * 未确认的 QoS&gt;0 消息及其 PUBCOMP 阶段和当前连接在途状态
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private transient final Map<Integer, OutboundEntry> outboundInflight = new LinkedHashMap<>();

    /**
     * 待发 PUBLISH FIFO 队列（存副本，不持有 ByteBuf）
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private transient final java.util.ArrayDeque<SessionMessage> outboundPending = new java.util.ArrayDeque<>();

    /**
     * 客户端声明的 Receive Maximum，服务端出站 QoS&gt;0 在途配额
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private volatile int clientReceiveMaximum = ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM;

    /**
     * 出站待发队列上限（0=不限制）
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private volatile int maxPendingMessages = 10000;

    /**
     * 是否已调度 drain 重试任务，避免同一时刻重复调度
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    @lombok.EqualsAndHashCode.Exclude
    @lombok.ToString.Exclude
    private transient boolean drainScheduled;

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
        session.setAtomicInteger(new AtomicInteger(0));
        session.setReplyMqttMessageMap(new ConcurrentHashMap<>());
        session.setQos2MsgCache(new ConcurrentHashMap<>());
        session.setTimeAckManager(timeAckManager);
        session.setStatus(SessionStatus.INIT);
        session.setMqttConnection(mqttConnection);
        session.setConnection(mqttConnection != null ? mqttConnection.getConnection() : null);
        session.setAddress(mqttConnection != null ? mqttConnection.getAddress() : null);
        session.setConnectionId(mqttConnection != null
                ? mqttConnection.idHash() : System.identityHashCode(session));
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
        this.connectionId = mqttConnection != null ? mqttConnection.idHash() : this.connectionId;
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
            current.cancelDelayClose();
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
     * 配置出站流控参数
     *
     * @param clientReceiveMaximum 客户端 Receive Maximum，非法值回退默认
     * @param maxPendingMessages   待发队列上限，0=不限制
     */
    public void configureOutbound(int clientReceiveMaximum, int maxPendingMessages) {
        this.clientReceiveMaximum = clientReceiveMaximum < 1
                ? ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM
                : Math.min(clientReceiveMaximum, ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM);
        this.maxPendingMessages = Math.max(0, maxPendingMessages);
    }

    /**
     * 出站 PUBLISH 入口
     * <p>
     * QoS0 直接交给连接；QoS&gt;0 受客户端 Receive Maximum 与待发 FIFO 约束。
     *
     * @param message 发布消息
     * @return 发送结果
     */
    public PublishResult sendPublish(MqttPublishMessage message) {
        return sendPublish(message, null);
    }

    /**
     * 出站 PUBLISH 入口（可指定预期连接）
     *
     * @param message       发布消息
     * @param expectedOwner 预期连接；非空时必须与当前绑定一致
     * @return 发送结果
     */
    public PublishResult sendPublish(MqttPublishMessage message, MqttConnection expectedOwner) {
        MqttConnection current = this.mqttConnection;
        if (current == null || (expectedOwner != null && current != expectedOwner)) {
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        if (message.fixedHeader().qosLevel().value() == 0) {
            return current.sendPublish(message);
        }
        if (message.variableHeader() == null || message.variableHeader().packetId() <= 0) {
            log.warn("invalid packet ID for outbound publish on [{}], skip publish", clientId);
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        synchronized (outboundLock) {
            current = this.mqttConnection;
            if (current == null || (expectedOwner != null && current != expectedOwner)) {
                MessageUtils.safeRelease(message);
                return PublishResult.NOT_OWNER;
            }
            if (!outboundPending.isEmpty() || activeInflightCount() >= clientReceiveMaximum) {
                return enqueue(message);
            }
            int packetId = message.variableHeader().packetId();
            SessionMessage stored = SessionMessage.of(clientId, message);
            PublishResult result = current.sendPublish(message);
            if (result == PublishResult.SUBMITTED) {
                trackOutbound(packetId, stored);
                return PublishResult.SUBMITTED;
            }
            if (result == PublishResult.NOT_SENT) {
                return enqueue(message);
            }
            return result == PublishResult.TOO_LARGE ? PublishResult.TOO_LARGE : PublishResult.NOT_OWNER;
        }
    }

    /**
     * 主动排空待发队列
     */
    public void drainOutbound() {
        drainOutbound(null);
    }

    /**
     * 主动排空待发队列（可限制到预期连接）
     *
     * @param expectedOwner 预期连接；非空时当前绑定必须一致
     */
    public void drainOutbound(MqttConnection expectedOwner) {
        synchronized (outboundLock) {
            drainOutboundLocked(expectedOwner);
        }
    }

    /**
     * 处理出站 ACK，释放配额并继续排空待发队列
     *
     * @param packetId 报文标识
     */
    public void onOutboundAck(int packetId) {
        onOutboundAck(packetId, null);
    }

    /**
     * 处理出站 ACK，释放配额并继续排空待发队列
     *
     * @param packetId 报文标识
     * @param source   收到 ACK 的连接（可空，默认会话当前连接）
     */
    public void onOutboundAck(int packetId, MqttConnection source) {
        synchronized (outboundLock) {
            if (outboundInflight.remove(packetId) == null) {
                return;
            }
            MqttConnection owner = source != null ? source : mqttConnection;
            if (owner != null) {
                owner.releaseOutboundAlias(packetId);
            }
            drainOutboundLocked(owner);
        }
    }

    /**
     * 重试耗尽时释放出站配额
     *
     * @param packetId 报文标识
     * @param owner    原持有配额的连接（可空）
     */
    public void onOutboundRetryExhausted(int packetId, MqttConnection owner) {
        synchronized (outboundLock) {
            if (outboundInflight.remove(packetId) != null && owner != null) {
                owner.releaseOutboundAlias(packetId);
            }
            drainOutboundLocked(owner);
        }
    }

    /**
     * 解绑前取出待发消息，并清空待发与在途状态
     *
     * @return 待发消息副本列表
     */
    public List<SessionMessage> drainPendingForDetach() {
        synchronized (outboundLock) {
            List<SessionMessage> pending = new ArrayList<>(outboundPending);
            outboundPending.clear();
            markOutboundDisconnected();
            return pending;
        }
    }

    /**
     * 将当前连接在途消息标记为断线待续传（takeover 时保留待发队列）
     */
    public void clearOutboundInflight() {
        synchronized (outboundLock) {
            markOutboundDisconnected();
        }
    }

    /**
     * 清空出站待发队列与在途配额
     */
    public void clearOutbound() {
        synchronized (outboundLock) {
            outboundPending.clear();
            outboundInflight.clear();
        }
    }

    /**
     * 待发队列深度
     *
     * @return 待发消息数
     */
    public int pendingCount() {
        synchronized (outboundLock) {
            return outboundPending.size();
        }
    }

    /**
     * 出站在途配额数
     *
     * @return 在途消息数
     */
    public int inflightCount() {
        synchronized (outboundLock) {
            return activeInflightCount();
        }
    }

    /**
     * 将消息副本转入待发队列并释放原消息
     *
     * @param message 发布消息
     * @return 入队结果；队列已满时返回 NOT_OWNER
     */
    private PublishResult enqueue(MqttPublishMessage message) {
        int limit = maxPendingMessages;
        if (limit > 0 && outboundPending.size() >= limit) {
            log.warn("outbound pending queue full for [{}], max={}, dropping topic={}",
                    clientId, limit, message.variableHeader().topicName());
            MetricsManagerHolder.get().recordDroppedMessage("outbound_pending_full");
            MessageUtils.safeRelease(message);
            return PublishResult.NOT_OWNER;
        }
        outboundPending.addLast(SessionMessage.of(clientId, message));
        MessageUtils.safeRelease(message);
        scheduleDrainRetryLocked();
        return PublishResult.SUBMITTED;
    }

    /**
     * 在持锁状态下按 FIFO 顺序排空待发队列
     *
     * @param expectedOwner 预期连接；非空时当前绑定必须一致
     */
    private void drainOutboundLocked(MqttConnection expectedOwner) {
        resumeUnackedLocked(expectedOwner);
        if (hasInactiveOutbound()) {
            return;
        }
        while (!outboundPending.isEmpty() && activeInflightCount() < clientReceiveMaximum) {
            MqttConnection current = this.mqttConnection;
            if (current == null || !current.isCurrent(this)) {
                return;
            }
            if (expectedOwner != null && current != expectedOwner) {
                return;
            }
            SessionMessage next = outboundPending.peekFirst();
            if (next == null) {
                return;
            }
            MqttPublishMessage message = next.toPublishMessage(this);
            if (message == null) {
                if (next.isExpired(System.currentTimeMillis())) {
                    outboundPending.pollFirst();
                    MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                    continue;
                }
                return;
            }
            int packetId = message.variableHeader().packetId();
            SessionMessage stored = SessionMessage.of(clientId, message);
            PublishResult result = current.sendPublish(message);
            if (result == PublishResult.SUBMITTED) {
                outboundPending.pollFirst();
                if (message.fixedHeader().qosLevel().value() > 0 && packetId > 0) {
                    trackOutbound(packetId, stored);
                }
                continue;
            }
            if (result == PublishResult.TOO_LARGE) {
                outboundPending.pollFirst();
                continue;
            }
            if (result == PublishResult.NOT_SENT) {
                MessageUtils.safeRelease(message);
                scheduleDrainRetryLocked();
                return;
            }
            return;
        }
    }

    /**
     * 重连后优先续传未确认的 PUBLISH/PUBREL，再处理离线与普通待发消息。
     *
     * @param expectedOwner 预期新连接
     */
    public void resumeOutbound(MqttConnection expectedOwner) {
        synchronized (outboundLock) {
            resumeUnackedLocked(expectedOwner);
        }
    }

    private void resumeUnackedLocked(MqttConnection expectedOwner) {
        if (outboundInflight.isEmpty()) {
            return;
        }
        MqttConnection current = this.mqttConnection;
        if (current == null || !current.isCurrent(this)
                || (expectedOwner != null && current != expectedOwner)) {
            return;
        }
        java.util.Iterator<Map.Entry<Integer, OutboundEntry>> iterator =
                outboundInflight.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Integer, OutboundEntry> next = iterator.next();
            OutboundEntry pending = next.getValue();
            if (pending.active) {
                continue;
            }
            if (pending.pubComp) {
                if (!writePublishRel(next.getKey(), current)) {
                    return;
                }
                pending.active = true;
                continue;
            }
            if (activeInflightCount() >= clientReceiveMaximum) {
                return;
            }
            MqttPublishMessage message = pending.message.toPublishMessage(this);
            if (message == null) {
                if (pending.message.isExpired(System.currentTimeMillis())) {
                    iterator.remove();
                    MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                    continue;
                }
                return;
            }
            PublishResult result = current.sendPublish(message);
            if (result == PublishResult.SUBMITTED) {
                pending.active = true;
                continue;
            }
            if (result == PublishResult.TOO_LARGE) {
                iterator.remove();
                continue;
            }
            if (result == PublishResult.NOT_SENT) {
                MessageUtils.safeRelease(message);
            }
            return;
        }
    }

    private void trackOutbound(int packetId, SessionMessage message) {
        outboundInflight.put(packetId, new OutboundEntry(message, false, true));
    }

    private int activeInflightCount() {
        int count = 0;
        for (OutboundEntry entry : outboundInflight.values()) {
            if (entry.active) {
                count++;
            }
        }
        return count;
    }

    private boolean hasInactiveOutbound() {
        for (OutboundEntry entry : outboundInflight.values()) {
            if (!entry.active) {
                return true;
            }
        }
        return false;
    }

    private void markOutboundDisconnected() {
        for (OutboundEntry entry : outboundInflight.values()) {
            entry.active = false;
            entry.message.setDup(true);
        }
    }

    /**
     * 调度一次 1 秒后的 drain 重试（必须持锁调用）
     */
    private void scheduleDrainRetryLocked() {
        if (drainScheduled || timeAckManager == null) {
            return;
        }
        drainScheduled = true;
        try {
            timeAckManager.newTimeout(timeout -> {
                synchronized (outboundLock) {
                    drainScheduled = false;
                    drainOutboundLocked(null);
                }
            }, 1, TimeUnit.SECONDS);
        } catch (RuntimeException e) {
            drainScheduled = false;
            log.warn("schedule outbound drain retry failed for [{}]", clientId, e);
        }
    }

    /**
     * QoS2 缓存条目
     *
     * @param message        发布消息
     * @param expiryAtMillis 绝对过期时间；null=不过期
     */
    public record Qos2CacheEntry(MqttPublishMessage message, Long expiryAtMillis) {
    }

    /**
     * 缓存 QoS 2 消息（委托三参数重载，不设置过期时间）
     *
     * @param messageId      消息 ID
     * @param publishMessage 发布消息
     * @return true 缓存成功；false 配额拒绝，此时已释放 publishMessage
     */
    public boolean cacheQos2Msg(int messageId, MqttPublishMessage publishMessage) {
        return cacheQos2Msg(messageId, publishMessage, null);
    }

    /**
     * 缓存 QoS 2 消息并记录绝对过期时间
     *
     * @param messageId      消息 ID
     * @param publishMessage 发布消息
     * @param expiryAtMillis 绝对过期时间；null=不过期
     * @return true 缓存成功；false 配额拒绝，此时已释放 publishMessage，调用方不得再次释放
     */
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
     * @return 发布消息；不存在返回 null
     */
    public MqttPublishMessage removeQos2Msg(int messageId) {
        Qos2CacheEntry entry = qos2MsgCache.remove(messageId);
        return entry == null ? null : entry.message();
    }

    /**
     * 从缓存中移除 QoS 2 条目（含过期时间）
     *
     * @param messageId 消息 ID
     * @return 缓存条目；不存在返回 null
     */
    public Qos2CacheEntry removeQos2CacheEntry(int messageId) {
        return qos2MsgCache.remove(messageId);
    }

    /**
     * 关闭设备连接
     * <p>
     * 仅清理连接瞬态资源并保留会话与连接的绑定关系，确保底层连接 dispose 时注册的
     * 关闭回调（遗愿发布、会话清理等）仍能正常触发。
     */
    public void close() {
        MqttConnection current = this.mqttConnection;
        this.clearTransientState();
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
        for (int attempts = 0; attempts < MAX_PACKET_ID; attempts++) {
            int value = atomicInteger.incrementAndGet();
            if (value > MAX_PACKET_ID) {
                atomicInteger.compareAndSet(value, 0);
                continue;
            }
            boolean idInUse;
            synchronized (outboundLock) {
                idInUse = outboundInflight.containsKey(value);
            }
            if (!qos2MsgCache.containsKey(value) && !idInUse) {
                return value;
            }
        }
        log.warn("all packet IDs in use for [{}] ({}), skip publish", clientId, MAX_PACKET_ID);
        return -1;
    }

    /**
     * 生成消息 ID
     *
     * @param type      消息类型
     * @param messageId 消息ID
     * @return 消息 ID
     */
    public long generateId(MqttMessageType type, Integer messageId) {
        return (long) connectionId << 32 | (long) type.value() << 28 | messageId << 4 >>> 4;
    }

    /**
     * 写入消息
     *
     * @param mqttMessage 消息体
     * @param retry       是否重试
     * @return true 首包已提交到连接；false 未提交（消息已释放）
     */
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

    /**
     * 发送 QoS2 PUBREL 并注册重试；重试耗尽时释放出站配额
     *
     * @param packetId      报文标识（对应服务端出站 PUBLISH）
     * @param expectedOwner 预期连接，可空
     * @return 首包是否提交
     */
    public boolean writePublishRel(int packetId, MqttConnection expectedOwner) {
        MqttConnection current = this.mqttConnection;
        if (current == null || (expectedOwner != null && current != expectedOwner)) {
            return false;
        }
        boolean submitted = current.write(MqttMessageBuilder.publishRelMessage(packetId), true,
                () -> onOutboundAck(packetId, expectedOwner != null ? expectedOwner : current));
        if (submitted) {
            synchronized (outboundLock) {
                OutboundEntry entry = outboundInflight.get(packetId);
                if (entry != null) {
                    entry.pubComp = true;
                }
            }
        }
        return submitted;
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
     * 清理连接相关状态并解除会话与连接的绑定
     * <p>
     * 调用后 {@link #mqttConnection} 与 {@link #connection} 均被置空，仅用于 SessionManager
     * 的 detach/takeover/destroy 等明确需要解绑的场景；必须在连接已 dispose 或已被
     * {@link MqttConnection#markSuperseded()}、且无在途消息处理时调用，
     * 否则底层关闭回调会因反向绑定失效而被忽略。
     * <p>
     * Phase A 已知限制：本方法不会取消 {@link TimeAckManager} 中已注册的旧连接重试
     * （重试 key 含 channel hash），接管/销毁时旧重试最多自行重试 5 次后停止；
     * 后续任务不得假设该方法会清空重试表。
     */
    public void clearConnectionState() {
        this.clearTransientState();
        this.mqttConnection = null;
        this.connection = null;
    }

    /**
     * 清理连接瞬态资源，但保留会话与连接的绑定
     */
    private void clearTransientState() {
        if (this.replyMqttMessageMap != null) {
            this.clearReplyMessage();
        }
        if (this.qos2MsgCache != null) {
            this.qos2MsgCache.values().forEach(entry -> MessageUtils.safeRelease(entry.message()));
            this.qos2MsgCache.clear();
        }
        MqttConnection current = this.mqttConnection;
        if (current != null) {
            current.cancelDelayClose();
        }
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

    private static final class OutboundEntry {

        private final SessionMessage message;
        private boolean pubComp;
        private boolean active;

        private OutboundEntry(SessionMessage message, boolean pubComp, boolean active) {
            this.message = message;
            this.pubComp = pubComp;
            this.active = active;
        }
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

        private Integer messageExpiryInterval;

        private Byte payloadFormat;

        private String contentType;

        private String responseTopic;

        private byte[] correlationData;

        private Map<String, String> userProperties;

        /**
         * 转换为可持久化属性（过期从实际发布时刻起算）
         *
         * @param publishedAtMillis 发布时刻
         * @return 属性对象
         */
        public PublishProperties toPublishProperties(long publishedAtMillis) {
            return PublishProperties.fromWill(this, publishedAtMillis);
        }

    }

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
     * <p>
     * 必须与 {@code topicRegistry.clear(session)} 配对：先由 registry 依据索引移除注册项，
     * 再调用本方法清空索引，避免 registry 残留。
     */
    public void clearSubscriptions() {
        subscriptions.clear();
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
