package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.SessionMessage;

import java.util.List;

/**
 * MQTT 会话生命周期管理
 * <p>
 * 连接计数契约：{@link #connect} 不递增连接数，调用方必须在 CONNACK 成功后执行
 * increment；{@link #detach}、{@link #disconnect}、{@link #destroy} 在连接被移除时
 * 各自递减一次（接管路径由旧连接递减，新连接仍由 CONNACK 成功方递增）。
 * <p>
 * 代际栅栏：会话 attach/takeover/destroy 会推进 generation，入站 wrapper 携带入队快照；
 * 处理阶段 generation 不一致或会话已 DESTROYED 的迟到消息会被丢弃（QoS0 可能丢失，
 * Phase A 取舍）。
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
     * 客户端 DISCONNECT（带来源消息的会话 generation 快照，用于丢弃被接管连接的迟到报文）
     * <p>
     * {@code expectedGeneration <= 0} 表示不校验（兼容未设置快照的自定义 MessageDispatcher）；
     * 内置 dispatcher 总是传 &gt;= 1 的值。
     *
     * @param session               会话
     * @param reasonCode            DISCONNECT 原因码
     * @param sessionExpiryOverride DISCONNECT 中的 Session Expiry（可空）
     * @param expectedGeneration    消息入队时的 session.generation
     */
    void disconnect(MqttSession session, byte reasonCode, Long sessionExpiryOverride, long expectedGeneration);

    /**
     * 客户端 DISCONNECT（以当前 generation 作为期望值）
     *
     * @param session               会话
     * @param reasonCode            DISCONNECT 原因码
     * @param sessionExpiryOverride DISCONNECT 中的 Session Expiry（可空）
     */
    default void disconnect(MqttSession session, byte reasonCode, Long sessionExpiryOverride) {
        disconnect(session, reasonCode, sessionExpiryOverride, session == null ? 0L : session.getGeneration());
    }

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
     * 回填离线补发未写出的尾部消息
     * <p>
     * 实现必须在替换会话映射的同一临界区内复核 {@code registry.get(clientId) == session}，
     * 避免 cleanStart 后污染新会话队列。回填尾部内部保序，但与检查点之后并发写入的新消息
     * 之间不保证全局顺序。
     * <p>
     * 默认实现丢弃尾部；仅适用于没有持久离线队列的替代实现，{@link DefaultSessionManager}
     * 必须覆写。
     *
     * @param session  原会话
     * @param messages 未写出的尾部（按原顺序）
     */
    default void requeue(MqttSession session, List<SessionMessage> messages) {
    }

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
     * 关闭过期调度
     * <p>
     * 仅停止会话过期 / Will 延迟调度，调用前必须先停止接收新连接。调用后
     * schedule/cancel 静默 no-op，但不销毁已有会话。
     */
    void shutdown();

    /**
     * CONNECT 被会话生命周期策略拒绝
     * <p>
     * {@code reasonCode} 使用 MQTT 5 CONNACK 原因码；v3 调用方按协议映射为
     * 0x02（Identifier rejected）。
     */
    class ConnectRejectedException extends RuntimeException {

        private final byte reasonCode;

        public ConnectRejectedException(byte reasonCode) {
            super("CONNECT rejected, reasonCode=" + (reasonCode & 0xFF));
            this.reasonCode = reasonCode;
        }

        public byte reasonCode() {
            return reasonCode;
        }
    }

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
