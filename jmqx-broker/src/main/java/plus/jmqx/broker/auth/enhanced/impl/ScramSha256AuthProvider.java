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
import java.util.Set;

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

    private static final int MAX_AUTH_DATA_BYTES = 8192;
    private static final int MAX_PARSED_CHARS = 8192;
    private static final int MAX_ATTRIBUTE_LENGTH = 1024;
    private static final int MAX_ATTRIBUTES = 4;
    private static final int MAX_USERNAME_CHARS = 256;
    private static final int MAX_NONCE_CHARS = 256;
    private static final Set<String> CLIENT_FIRST_ATTRIBUTES = Set.of("n", "r");
    private static final Set<String> CLIENT_FINAL_ATTRIBUTES = Set.of("c", "r", "p");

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
     * 凭据存储访问与 HMAC 校验可能阻塞，不得在 EventLoop 执行。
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
                return AuthStep.failure(AuthStep.MALFORMED_PACKET);
            }
            if (clientData != null && clientData.length > MAX_AUTH_DATA_BYTES) {
                finished = true;
                return AuthStep.failure(AuthStep.MALFORMED_PACKET);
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
            } catch (IllegalArgumentException e) {
                finished = true;
                return AuthStep.failure(AuthStep.MALFORMED_PACKET);
            } catch (RuntimeException e) {
                // 存储等基础设施异常交由 EnhancedAuthExecutor 映射为 0x87 并记录
                finished = true;
                throw e;
            }
        }

        @Override
        public void close() {
            if (storedKey != null) {
                Arrays.fill(storedKey, (byte) 0);
            }
            if (serverKey != null) {
                Arrays.fill(serverKey, (byte) 0);
            }
            storedKey = null;
            serverKey = null;
            clientFirstBare = null;
            gs2Header = null;
            serverFirst = null;
            combinedNonce = null;
            finished = true;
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
            Map<String, String> attributes = parseAttributes(bare, CLIENT_FIRST_ATTRIBUTES);
            if (attributes.size() != 2) {
                throw new IllegalArgumentException("bad client-first");
            }
            String rawUsername = attributes.get("n");
            String nonce = attributes.get("r");
            if (rawUsername == null || nonce == null) {
                throw new IllegalArgumentException("bad client-first");
            }
            validateCharacters(rawUsername);
            validateCharacters(nonce);
            if (nonce.length() > MAX_NONCE_CHARS) {
                throw new IllegalArgumentException("client nonce too long");
            }
            String username = unescape(rawUsername);
            if (username.isEmpty() || username.length() > MAX_USERNAME_CHARS) {
                throw new IllegalArgumentException("bad username");
            }
            if (context.username() != null && !context.username().isEmpty()
                    && !context.username().equals(username)) {
                return AuthStep.failure(AuthStep.NOT_AUTHORIZED);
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
            Map<String, String> attributes = parseAttributes(text, CLIENT_FINAL_ATTRIBUTES);
            if (attributes.size() != 3) {
                throw new IllegalArgumentException("bad client-final");
            }
            String channelBinding = attributes.get("c");
            String nonce = attributes.get("r");
            String proofValue = attributes.get("p");
            if (channelBinding == null || nonce == null || proofValue == null) {
                throw new IllegalArgumentException("bad client-final");
            }
            validateCharacters(nonce);
            String expectedBinding = Base64.getEncoder()
                    .encodeToString(gs2Header.getBytes(StandardCharsets.UTF_8));
            if (!expectedBinding.equals(channelBinding) || !combinedNonce.equals(nonce)) {
                return AuthStep.failure(AuthStep.NOT_AUTHORIZED);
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
                return AuthStep.failure(AuthStep.NOT_AUTHORIZED);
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

        private static Map<String, String> parseAttributes(String text, Set<String> allowed) {
            if (text.length() > MAX_PARSED_CHARS) {
                throw new IllegalArgumentException("scram message too long");
            }
            Map<String, String> attributes = new LinkedHashMap<>();
            int start = 0;
            while (true) {
                int comma = text.indexOf(',', start);
                int end = comma < 0 ? text.length() : comma;
                int eq = text.indexOf('=', start);
                if (eq <= start || eq >= end) {
                    throw new IllegalArgumentException("bad scram attribute");
                }
                String key = text.substring(start, eq);
                String value = text.substring(eq + 1, end);
                if (key.length() != 1 || value.isEmpty()
                        || value.length() > MAX_ATTRIBUTE_LENGTH
                        || !allowed.contains(key)
                        || attributes.size() >= MAX_ATTRIBUTES
                        || attributes.putIfAbsent(key, value) != null) {
                    throw new IllegalArgumentException("bad scram attribute");
                }
                if (comma < 0) {
                    return attributes;
                }
                start = comma + 1;
            }
        }

        private static void validateCharacters(String value) {
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c < 0x21 || c > 0x7E || c == ',') {
                    throw new IllegalArgumentException("bad scram character");
                }
            }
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
