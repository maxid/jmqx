package plus.jmqx.broker.auth.enhanced.impl;

import plus.jmqx.broker.auth.enhanced.ScramCredential;
import plus.jmqx.broker.auth.enhanced.ScramCredentialStore;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 内存 SCRAM verifier 存储；默认空，供测试/示例使用。
 *
 * @author maxid
 * @since 2026/12/6
 */
public class InMemoryScramCredentialStore implements ScramCredentialStore {

    private final ConcurrentHashMap<String, ScramCredential> credentials = new ConcurrentHashMap<>();

    /**
     * 注册/覆盖 verifier。
     *
     * @param username   用户名
     * @param credential verifier
     */
    public void put(String username, ScramCredential credential) {
        credentials.put(Objects.requireNonNull(username, "username"),
                Objects.requireNonNull(credential, "credential"));
    }

    /**
     * 移除 verifier；{@code username} 为 {@code null} 时忽略。
     *
     * @param username 用户名
     */
    public void remove(String username) {
        if (username != null) {
            credentials.remove(username);
        }
    }

    @Override
    public ScramCredential lookup(String username) {
        return username == null ? null : credentials.get(username);
    }
}
