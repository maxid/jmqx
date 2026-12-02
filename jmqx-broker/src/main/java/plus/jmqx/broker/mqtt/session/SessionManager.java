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
