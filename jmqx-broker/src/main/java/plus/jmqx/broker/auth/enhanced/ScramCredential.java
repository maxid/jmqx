package plus.jmqx.broker.auth.enhanced;

import java.util.Objects;

/**
 * SCRAM 服务端 verifier；不包含明文密码。
 *
 * @param salt       随机盐，至少 16 字节
 * @param iterations PBKDF2 迭代次数，至少 4096
 * @param storedKey  H(ClientKey)，32 字节
 * @param serverKey  HMAC(SaltedPassword, "Server Key")，32 字节
 * @author maxid
 * @since 2026/12/6
 */
public record ScramCredential(byte[] salt, int iterations, byte[] storedKey, byte[] serverKey) {

    public ScramCredential {
        Objects.requireNonNull(salt, "salt");
        Objects.requireNonNull(storedKey, "storedKey");
        Objects.requireNonNull(serverKey, "serverKey");
        salt = salt.clone();
        storedKey = storedKey.clone();
        serverKey = serverKey.clone();
        if (salt.length < 16) {
            throw new IllegalArgumentException("scram salt must be at least 16 bytes");
        }
        if (iterations < 4096) {
            throw new IllegalArgumentException("scram iterations must be >= 4096");
        }
        if (storedKey.length != 32 || serverKey.length != 32) {
            throw new IllegalArgumentException("scram keys must be 32 bytes");
        }
    }

    @Override
    public byte[] salt() {
        return salt.clone();
    }

    @Override
    public byte[] storedKey() {
        return storedKey.clone();
    }

    @Override
    public byte[] serverKey() {
        return serverKey.clone();
    }
}
