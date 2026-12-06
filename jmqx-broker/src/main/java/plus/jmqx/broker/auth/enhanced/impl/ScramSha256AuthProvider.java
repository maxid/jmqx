package plus.jmqx.broker.auth.enhanced.impl;

import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.auth.enhanced.ScramCredential;
import plus.jmqx.broker.auth.enhanced.ScramCredentialStore;
import plus.jmqx.broker.auth.enhanced.ScramCredentials;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * SCRAM-SHA-256（无 channel binding）。
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class ScramSha256AuthProvider implements EnhancedAuthProvider {

    public static final String METHOD = "SCRAM-SHA-256";

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final byte[] EMPTY = new byte[0];
    private static final byte[] FAKE_SECRET = new byte[32];

    static {
        RANDOM.nextBytes(FAKE_SECRET);
    }

    private final ScramCredentialStore store;

    /**
     * 使用空凭据存储（永不认证成功），仅用于 SPI 占位。
     */
    public ScramSha256AuthProvider() {
        this(username -> null);
    }

    /**
     * @param store verifier 存储
     */
    public ScramSha256AuthProvider(ScramCredentialStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    @Override
    public String method() {
        return METHOD;
    }

    /**
     * PBKDF2（含未知用户的假 verifier 路径）不得在 EventLoop 执行。
     *
     * @return true
     */
    @Override
    public boolean requiresOffload() {
        return true;
    }

    @Override
    public EnhancedAuthSession start(EnhancedAuthContext context) {
        return new Session(store, context);
    }

    private static final class Session implements EnhancedAuthSession {

        private final ScramCredentialStore store;
        private final EnhancedAuthContext context;

        private String clientFirstBare;
        private String gs2Header;
        private String serverFirst;
        private String combinedNonce;
        private byte[] storedKey;
        private byte[] serverKey;
        private boolean awaitingFinal;
        private boolean finished;

        private Session(ScramCredentialStore store, EnhancedAuthContext context) {
            this.store = store;
            this.context = context;
        }

        @Override
        public AuthStep next(byte[] clientData) {
            if (finished) {
                return AuthStep.failure((byte) 0x81);
            }
            String text = new String(clientData == null ? EMPTY : clientData, StandardCharsets.UTF_8);
            try {
                AuthStep step = awaitingFinal ? second(text) : first(text);
                if (step.status() == AuthStep.Status.CONTINUE) {
                    awaitingFinal = true;
                } else {
                    finished = true;
                }
                return step;
            } catch (RuntimeException e) {
                finished = true;
                return AuthStep.failure((byte) 0x81);
            }
        }

        private AuthStep first(String text) {
            int first = text.indexOf(',');
            int second = text.indexOf(',', first + 1);
            if (first <= 0 || second <= first) {
                throw new IllegalArgumentException("bad gs2 header");
            }
            String flag = text.substring(0, first);
            String authzid = text.substring(first + 1, second);
            if (!"n".equals(flag) && !"y".equals(flag)) {
                throw new IllegalArgumentException("unsupported channel binding");
            }
            if (!authzid.isEmpty()) {
                throw new IllegalArgumentException("authzid not supported");
            }
            String gs2 = text.substring(0, second + 1);
            String bare = text.substring(second + 1);
            Map<String, String> attributes = parseAttributes(bare);
            if (attributes.size() != 2) {
                throw new IllegalArgumentException("bad client-first");
            }
            String username = unescape(attributes.get("n"));
            String nonce = attributes.get("r");
            if (username == null || username.isEmpty() || nonce == null || nonce.isEmpty()) {
                throw new IllegalArgumentException("bad client-first");
            }
            if (context.username() != null && !context.username().equals(username)) {
                return AuthStep.failure((byte) 0x87);
            }

            ScramCredential credential = store.lookup(username);
            if (credential == null) {
                credential = fakeCredential(username);
            }

            String serverNonce = randomNonce();
            String combined = nonce + serverNonce;
            String value = "r=" + combined + ",s="
                    + Base64.getEncoder().encodeToString(credential.salt())
                    + ",i=" + credential.iterations();

            this.clientFirstBare = bare;
            this.gs2Header = gs2;
            this.serverFirst = value;
            this.combinedNonce = combined;
            this.storedKey = credential.storedKey();
            this.serverKey = credential.serverKey();
            return AuthStep.cont(value.getBytes(StandardCharsets.UTF_8));
        }

        private AuthStep second(String text) {
            Map<String, String> attributes = parseAttributes(text);
            if (attributes.size() != 3) {
                throw new IllegalArgumentException("bad client-final");
            }
            String channelBinding = attributes.get("c");
            String nonce = attributes.get("r");
            String proofValue = attributes.get("p");
            if (channelBinding == null || nonce == null || proofValue == null) {
                throw new IllegalArgumentException("bad client-final");
            }
            String expectedBinding = Base64.getEncoder()
                    .encodeToString(gs2Header.getBytes(StandardCharsets.UTF_8));
            if (!expectedBinding.equals(channelBinding) || !combinedNonce.equals(nonce)) {
                return AuthStep.failure((byte) 0x87);
            }

            byte[] proof = Base64.getDecoder().decode(proofValue);
            if (proof.length != 32) {
                throw new IllegalArgumentException("bad proof length");
            }
            String withoutProof = "c=" + channelBinding + ",r=" + nonce;
            String authMessage = clientFirstBare + "," + serverFirst + "," + withoutProof;

            byte[] clientSignature = ScramCredentials.hmac(storedKey, authMessage);
            byte[] clientKey = xor(proof, clientSignature);
            byte[] computed = ScramCredentials.sha256(clientKey);
            if (!MessageDigest.isEqual(computed, storedKey)) {
                return AuthStep.failure((byte) 0x87);
            }
            byte[] serverSignature = ScramCredentials.hmac(serverKey, authMessage);
            return AuthStep.success(("v=" + Base64.getEncoder().encodeToString(serverSignature))
                    .getBytes(StandardCharsets.UTF_8));
        }

        private static ScramCredential fakeCredential(String username) {
            // 按用户名确定性派生，使同一用户名的 s= 在进程内保持稳定，避免重连比对导致用户枚举
            byte[] saltSeed = ScramCredentials.hmac(FAKE_SECRET, "salt:" + username);
            byte[] storedSeed = ScramCredentials.hmac(FAKE_SECRET, "stored:" + username);
            byte[] serverSeed = ScramCredentials.hmac(FAKE_SECRET, "server:" + username);
            // 与已知用户一样直接使用预计算密钥，不执行 PBKDF2；真假用户最终都只做 proof 校验
            return new ScramCredential(Arrays.copyOf(saltSeed, 16), 4096,
                    Arrays.copyOf(storedSeed, 32), Arrays.copyOf(serverSeed, 32));
        }

        private static String randomNonce() {
            byte[] bytes = new byte[18];
            RANDOM.nextBytes(bytes);
            return Base64.getEncoder().withoutPadding().encodeToString(bytes);
        }

        private static Map<String, String> parseAttributes(String text) {
            Map<String, String> attributes = new LinkedHashMap<>();
            for (String part : text.split(",", -1)) {
                int eq = part.indexOf('=');
                if (eq <= 0) {
                    throw new IllegalArgumentException("bad scram attribute");
                }
                String key = part.substring(0, eq);
                String value = part.substring(eq + 1);
                if (key.length() != 1 || value.isEmpty()
                        || attributes.putIfAbsent(key, value) != null) {
                    throw new IllegalArgumentException("bad scram attribute");
                }
            }
            return attributes;
        }

        private static String unescape(String value) {
            if (value == null) {
                return null;
            }
            StringBuilder out = new StringBuilder(value.length());
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c != '=') {
                    out.append(c);
                    continue;
                }
                if (i + 2 >= value.length()) {
                    throw new IllegalArgumentException("bad username escape");
                }
                String hex = value.substring(i + 1, i + 3);
                if ("2C".equals(hex)) {
                    out.append(',');
                } else if ("3D".equals(hex)) {
                    out.append('=');
                } else {
                    throw new IllegalArgumentException("unsupported username escape");
                }
                i += 2;
            }
            return out.toString();
        }

        private static byte[] xor(byte[] a, byte[] b) {
            byte[] out = new byte[32];
            for (int i = 0; i < 32; i++) {
                out[i] = (byte) (a[i] ^ b[i]);
            }
            return out;
        }
    }
}
