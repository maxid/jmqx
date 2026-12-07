package plus.jmqx.broker.mqtt;

import plus.jmqx.broker.auth.enhanced.ScramCredentials;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * 网络测试用 SCRAM 客户端计算。
 *
 * @author maxid
 * @since 2026/12/6
 */
final class ScramTestClient {

    private ScramTestClient() {
    }

    static String clientFirst(String username, String nonce) {
        return "n,,n=" + username + ",r=" + nonce;
    }

    static String clientFinal(String clientFirst, String serverFirst, String password,
                              byte[] salt, int iterations) {
        String combined = attribute(serverFirst, "r");
        String bare = clientFirst.substring(clientFirst.indexOf(",,") + 2);
        String withoutProof = "c=biws,r=" + combined;
        String authMessage = bare + "," + serverFirst + "," + withoutProof;
        byte[] salted = ScramCredentials.saltedPassword(password, salt, iterations);
        byte[] clientKey = ScramCredentials.hmac(salted, "Client Key");
        byte[] storedKey = ScramCredentials.sha256(clientKey);
        byte[] signature = ScramCredentials.hmac(storedKey, authMessage);
        byte[] proof = new byte[32];
        for (int i = 0; i < 32; i++) {
            proof[i] = (byte) (clientKey[i] ^ signature[i]);
        }
        return withoutProof + ",p=" + Base64.getEncoder().encodeToString(proof);
    }

    /**
     * 计算服务端最终签名（server-final 的 v=），用于校验 CONNACK 完整性。
     */
    static String serverSignature(String clientFirst, String serverFirst, String password,
                                  byte[] salt, int iterations) {
        String combined = attribute(serverFirst, "r");
        String bare = clientFirst.substring(clientFirst.indexOf(",,") + 2);
        String withoutProof = "c=biws,r=" + combined;
        String authMessage = bare + "," + serverFirst + "," + withoutProof;
        byte[] salted = ScramCredentials.saltedPassword(password, salt, iterations);
        byte[] serverKey = ScramCredentials.hmac(salted, "Server Key");
        return Base64.getEncoder().encodeToString(ScramCredentials.hmac(serverKey, authMessage));
    }

    static String attribute(String message, String name) {
        for (String part : message.split(",", -1)) {
            int eq = part.indexOf('=');
            if (eq > 0 && part.substring(0, eq).equals(name)) {
                return part.substring(eq + 1);
            }
        }
        throw new IllegalArgumentException("missing " + name);
    }

    static String utf8(byte[] data) {
        return new String(data, StandardCharsets.UTF_8);
    }
}
