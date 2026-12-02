package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * CONNECT 生命周期结果
 *
 * @param session               会话
 * @param sessionPresent        是否恢复旧会话
 * @param assignedClientId      服务端分配 ID（可空）
 * @param sessionExpiryInterval 服务端最终采用的会话过期（秒）
 * @author maxid
 * @since 2026/12/2
 */
public record ConnectResult(MqttSession session, boolean sessionPresent,
                            String assignedClientId, long sessionExpiryInterval) {
}
