package plus.jmqx.broker.auth.enhanced;

/**
 * SCRAM verifier 存储。
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface ScramCredentialStore {

    /**
     * 按用户名查找 verifier。
     *
     * @param username 用户名
     * @return verifier；不存在返回 null
     */
    ScramCredential lookup(String username);
}
