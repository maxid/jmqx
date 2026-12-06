package plus.jmqx.broker.auth.enhanced;

import java.util.Objects;

/**
 * SCRAM 服务端 verifier；不包含明文密码。
 * <p>注意：本记录不是 {@code byte[]} 数据的内容值类型；record 自动生成的
 * {@link #equals(Object)} / {@link #hashCode()} 比较的是数组引用。需要按内容比较时，
 * 请使用 {@link #salt()} / {@link #storedKey()} / {@link #serverKey()} 并自行比较数组内容。</p>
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
