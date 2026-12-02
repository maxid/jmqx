package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * MQTT 会话生命周期管理
 * <p>
 * 连接计数契约：{@link #connect} 不递增连接数，调用方必须在 CONNACK 成功后执行
 * increment；{@link #detach}、{@link #disconnect}、{@link #destroy} 在连接被移除时
 * 各自递减一次（接管路径由旧连接递减，新连接仍由 CONNACK 成功方递增）。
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
