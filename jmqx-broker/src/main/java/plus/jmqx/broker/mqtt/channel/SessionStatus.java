package plus.jmqx.broker.mqtt.channel;

/**
 * 设备状态
 *
 * @author maxid
 * @since 2025/4/11 09:44
 */
public enum SessionStatus {

    /**
     * 初始化
     */
    INIT,
    /**
     * 认证失败
     */
    AUTH_FAILED,
    /**
     * 在线
     */
    ONLINE,
    /**
     * 离线
     */
    OFFLINE,
    /**
     * 已销毁
     */
    DESTROYED

}
