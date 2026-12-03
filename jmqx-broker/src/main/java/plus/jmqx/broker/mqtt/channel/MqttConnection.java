package plus.jmqx.broker.mqtt.channel;

import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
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
import java.util.concurrent.atomic.AtomicBoolean;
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
