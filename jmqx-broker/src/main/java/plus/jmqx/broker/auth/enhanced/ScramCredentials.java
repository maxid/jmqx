package plus.jmqx.broker.auth.enhanced;

import javax.crypto.Mac;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Objects;

/**
 * SCRAM 派生工具；仅用于凭据生成/测试，不进入连接热路径。
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class ScramCredentials {

    private static final int KEY_BYTES = 32;

    private ScramCredentials() {
    }

    /**
     * 从明文密码生成 verifier。
     *
     * @param username   用户名（不参与派生，仅用于调用点可读性）
     * @param password   明文密码
     * @param salt       盐
     * @param iterations 迭代次数
     * @return verifier
     */
    public static ScramCredential fromPassword(String username, String password,
                                               byte[] salt, int iterations) {
        Objects.requireNonNull(username, "username");
        Objects.requireNonNull(password, "password");
        byte[] salted = saltedPassword(password, salt, iterations);
        byte[] clientKey = hmac(salted, "Client Key");
        byte[] storedKey = sha256(clientKey);
        byte[] serverKey = hmac(salted, "Server Key");
        return new ScramCredential(salt, iterations, storedKey, serverKey);
    }

    /**
     * PBKDF2-HMAC-SHA-256 派生 SaltedPassword。
     *
     * @param password   明文密码
     * @param salt       盐
     * @param iterations 迭代次数
     * @return SaltedPassword（32 字节）
     */
    public static byte[] saltedPassword(String password, byte[] salt, int iterations) {
        try {
            PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, iterations, KEY_BYTES * 8);
            return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256")
                    .generateSecret(spec).getEncoded();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("PBKDF2WithHmacSHA256 unavailable", e);
        }
    }

    /**
     * HMAC-SHA-256。
     *
     * @param key  密钥
     * @param data UTF-8 数据
     * @return MAC
     */
    public static byte[] hmac(byte[] key, String data) {
        return hmac(key, data.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * HMAC-SHA-256。
     *
     * @param key  密钥
     * @param data 数据
     * @return MAC
     */
    public static byte[] hmac(byte[] key, byte[] data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    /**
     * SHA-256。
     *
     * @param data 数据
     * @return 摘要
     */
    public static byte[] sha256(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * Base64 编码（无换行）。
     *
     * @param data 数据
     * @return 编码字符串
     */
    public static String base64(byte[] data) {
        return Base64.getEncoder().encodeToString(data);
    }
}
