package plus.jmqx.broker.mqtt.channel;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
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
     * <p>
     * 仅清理连接瞬态资源并保留会话与连接的绑定关系，确保底层连接 dispose 时注册的
     * 关闭回调（遗愿发布、会话清理等）仍能正常触发。
     */
    public void close() {
        MqttConnection current = this.mqttConnection;
        this.clearTransientState();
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
        MqttConnection current = this.mqttConnection;
        if (current == null) {
            MessageUtils.safeRelease(mqttMessage);
            return false;
        }
        return current.write(mqttMessage, retry);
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
            this.qos2MsgCache.values().forEach(MessageUtils::safeRelease);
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
