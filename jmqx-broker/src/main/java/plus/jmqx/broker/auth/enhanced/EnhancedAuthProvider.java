package plus.jmqx.broker.auth.enhanced;

/**
 * 增强认证方法提供者。
 * <p>实现必须无状态或线程安全；每个连接每次交换通过 {@link #start} 创建新会话。</p>
 *
 * <p>调用契约：核心先调用 {@link #start(EnhancedAuthContext)}，随后立即调用一次
 * {@link EnhancedAuthSession#next(byte[])}，参数为 CONNECT/AUTH 报文中 0x19 Authentication Data
 * 载荷（缺失时为空数组）。{@link #start} 不得返回 null；会话返回 SUCCESS 或 FAILURE 后，
 * 核心不会再调用 {@link EnhancedAuthSession#next(byte[])}。</p>
 *
 * <p>{@link #requiresOffload()} 为 true 表示 {@link #start} / {@link EnhancedAuthSession#next(byte[])}
 * 可能阻塞，核心会将其卸载到认证线程池；{@link EnhancedAuthSession#close()} 是独立的清理调用，
 * 不受该标志影响。</p>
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
     * <p>核心创建会话后会立即调用一次 {@link EnhancedAuthSession#next(byte[])}
     * 处理 CONNECT/AUTH 的 0x19 Authentication Data。</p>
     *
     * @param context 认证上下文
     * @return 会话，不得为 null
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
