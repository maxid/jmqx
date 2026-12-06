package plus.jmqx.broker.auth.enhanced;

/**
 * 增强认证方法提供者。
 * <p>实现必须无状态或线程安全；每个连接每次交换通过 {@link #start} 创建新会话。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface EnhancedAuthProvider {

    /**
     * 方法名，必须与 CONNECT/AUTH 的 Authentication Method 完全一致。
     *
     * @return 方法名
     */
    String method();

    /**
     * 为一次认证交换创建会话。
     *
     * @param context 认证上下文
     * @return 会话
     */
    EnhancedAuthSession start(EnhancedAuthContext context);

    /**
     * start/next 是否可能阻塞；true 时核心卸载到认证线程池。
     *
     * @return 是否需要卸载
     */
    default boolean requiresOffload() {
        return false;
    }
}
