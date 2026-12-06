package plus.jmqx.broker.auth.enhanced;

/**
 * SCRAM verifier 存储。
 * <p>实现可能被多个认证线程并发调用，{@link #lookup(String)} 必须线程安全。
 * {@code lookup(null)} 与未知用户都必须返回 {@code null}，不得抛出异常。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface ScramCredentialStore {

    /**
     * 按用户名查找 verifier。
     *
     * @param username 用户名；允许为 {@code null}
     * @return verifier；{@code username} 为 {@code null} 或用户不存在时返回 {@code null}
     */
    ScramCredential lookup(String username);
}
