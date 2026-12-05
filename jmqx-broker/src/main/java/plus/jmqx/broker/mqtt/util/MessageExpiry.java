package plus.jmqx.broker.mqtt.util;

/**
 * MQTT 5 Message Expiry 计算工具
 *
 * @author maxid
 * @since 2026/12/5
 */
public final class MessageExpiry {

    private MessageExpiry() {
    }

    /**
     * 将 Publication Expiry Interval（秒，无符号 32 位）转换为绝对过期时间
     *
     * @param intervalSeconds 间隔秒数；null 表示未设置
     * @param receivedAtMillis 接收时刻
     * @return 绝对过期时间；未设置返回 null
     */
    public static Long expiryAt(Integer intervalSeconds, long receivedAtMillis) {
        if (intervalSeconds == null) {
            return null;
        }
        return receivedAtMillis + Integer.toUnsignedLong(intervalSeconds) * 1000L;
    }

    /**
     * 计算剩余秒数（向上取整）
     *
     * @param expiryAtMillis 绝对过期时间；null 表示不过期
     * @param nowMillis       当前时刻
     * @return 剩余秒数；不过期返回 null，已过期返回 0
     */
    public static Long remainingSeconds(Long expiryAtMillis, long nowMillis) {
        if (expiryAtMillis == null) {
            return null;
        }
        long remainingMillis = expiryAtMillis - nowMillis;
        if (remainingMillis <= 0) {
            return 0L;
        }
        return (remainingMillis + 999L) / 1000L;
    }

    /**
     * 判断是否已过期
     *
     * @param expiryAtMillis 绝对过期时间；null 表示不过期
     * @param nowMillis       当前时刻
     * @return 是否过期
     */
    public static boolean expired(Long expiryAtMillis, long nowMillis) {
        return expiryAtMillis != null && expiryAtMillis <= nowMillis;
    }
}
