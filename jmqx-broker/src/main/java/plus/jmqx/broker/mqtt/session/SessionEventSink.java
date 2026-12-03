package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * 会话关闭事件回调
 * <p>
 * 契约：实现必须非阻塞，不得抛出异常，也不得同步回调 {@link SessionManager}
 * （避免在会话生命周期锁内重入）。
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
