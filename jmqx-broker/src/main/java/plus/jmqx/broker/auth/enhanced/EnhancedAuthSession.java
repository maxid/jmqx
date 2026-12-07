package plus.jmqx.broker.auth.enhanced;

/**
 * 一次增强认证交换的会话；由核心在连接 EventLoop（或认证线程池）调用。
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface EnhancedAuthSession {

    /**
     * 处理客户端数据并返回下一步；不得返回 null。
     *
     * @param clientData 客户端数据，允许空数组
     * @return 下一步
     */
    AuthStep next(byte[] clientData);

    /**
     * 交换中止/连接关闭时释放状态。
     * <p>核心保证本方法不与 {@link #next(byte[])} 并发；正常在连接 EventLoop 上调用。
     * 连接销毁且 EventLoop 已终止时，可能在调用方线程执行，因此实现必须幂等、非阻塞且快速；
     * 需要阻塞的清理逻辑必须由 provider 自行异步执行。</p>
     */
    default void close() {
    }
}
