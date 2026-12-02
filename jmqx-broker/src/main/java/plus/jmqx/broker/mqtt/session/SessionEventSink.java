package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * 会话关闭事件回调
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
