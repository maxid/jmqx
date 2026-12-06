package plus.jmqx.broker.auth.enhanced;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

final class ScramTestSupport {

    private static final int KEY_BYTES = 32;

    private ScramTestSupport() {
    }

    static String utf8(byte[] data) {
        return new String(data, StandardCharsets.UTF_8);
    }

    static byte[] utf8(String data) {
        return data.getBytes(StandardCharsets.UTF_8);
    }

    static String attribute(String message, String name) {
        for (String part : message.split(",", -1)) {
            int eq = part.indexOf('=');
            if (eq > 0 && part.substring(0, eq).equals(name)) {
                return part.substring(eq + 1);
            }
        }
        throw new IllegalArgumentException("missing attribute " + name + " in " + message);
    }

    static Exchange exchange(String password, byte[] salt, int iterations,
                             String clientFirst, String serverFirst) {
        return exchange(password, salt, iterations, clientFirst, serverFirst, "n,,");
    }

    static Exchange exchange(String password, byte[] salt, int iterations,
                             String clientFirst, String serverFirst, String gs2Header) {
        String combined = attribute(serverFirst, "r");
        String clientFirstBare = clientFirst.substring(clientFirst.indexOf(",,") + 2);
        String channelBinding = Base64.getEncoder().encodeToString(utf8(gs2Header));
        String withoutProof = "c=" + channelBinding + ",r=" + combined;
        String authMessage = clientFirstBare + "," + serverFirst + "," + withoutProof;

        byte[] salted = ScramCredentials.saltedPassword(password, salt, iterations);
        byte[] clientKey = ScramCredentials.hmac(salted, "Client Key");
        byte[] storedKey = ScramCredentials.sha256(clientKey);
        byte[] clientSignature = ScramCredentials.hmac(storedKey, authMessage);
        byte[] proof = xor(clientKey, clientSignature);
        byte[] serverKey = ScramCredentials.hmac(salted, "Server Key");
        byte[] serverSignature = ScramCredentials.hmac(serverKey, authMessage);

        return new Exchange(withoutProof + ",p=" + Base64.getEncoder().encodeToString(proof),
                Base64.getEncoder().encodeToString(serverSignature));
    }

    private static byte[] xor(byte[] a, byte[] b) {
        byte[] out = new byte[KEY_BYTES];
        for (int i = 0; i < KEY_BYTES; i++) {
            out[i] = (byte) (a[i] ^ b[i]);
        }
        return out;
    }

    record Exchange(String clientFinal, String serverSignature) {
    }
}
