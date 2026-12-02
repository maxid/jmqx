package plus.jmqx.broker.mqtt.session;

import plus.jmqx.broker.mqtt.channel.MqttSession;

/**
 * CONNECT 生命周期请求
 *
 * @param clientId               最终 clientId
 * @param assignedClientId       服务端分配 ID（可空）
 * @param username               用户名
 * @param protocolVersion        协议版本
 * @param keepalive              Keep Alive（秒）
 * @param cleanStart             cleanStart / cleanSession
 * @param sessionExpiryInterval  请求的会话过期（秒）
 * @param will                   遗愿（可空）
 * @author maxid
 * @since 2026/12/2
 */
public record ConnectRequest(String clientId, String assignedClientId, String username,
                             byte protocolVersion, long keepalive, boolean cleanStart,
                             long sessionExpiryInterval, MqttSession.Will will) {
}
