package plus.jmqx.broker.auth.enhanced;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.impl.InMemoryScramCredentialStore;
import plus.jmqx.broker.auth.enhanced.impl.ScramSha256AuthProvider;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static plus.jmqx.broker.auth.enhanced.ScramTestSupport.utf8;

class ScramSha256AuthProviderTest {

    static final String USER = "user";
    static final String PASSWORD = "pencil";
    static final byte[] SALT = Base64.getDecoder().decode("W22ZaJ0SNY7soEsUEjb6gQ==");
    static final String CLIENT_NONCE = "rOprNGfwEbeRWgbNEkqO";
    static final String CLIENT_FIRST = "n,,n=user,r=" + CLIENT_NONCE;

    static ScramSha256AuthProvider provider() {
        return provider(USER, PASSWORD);
    }

    static ScramSha256AuthProvider provider(String user, String password) {
        InMemoryScramCredentialStore store = new InMemoryScramCredentialStore();
        store.put(user, ScramCredentials.fromPassword(user, password, SALT, 4096));
        return new ScramSha256AuthProvider(store);
    }

    static EnhancedAuthContext context(String username) {
        return new EnhancedAuthContext("c1", username, ScramSha256AuthProvider.METHOD, (byte) 5, false);
    }

    static AuthStep startAndFirst(EnhancedAuthSession session) {
        return session.next(utf8(CLIENT_FIRST));
    }

    private static byte[] providerSecret() throws ReflectiveOperationException {
        Field field = ScramSha256AuthProvider.class.getDeclaredField("FAKE_SECRET");
        field.setAccessible(true);
        return (byte[]) field.get(null);
    }

    private static byte[] sessionBytes(EnhancedAuthSession session, String name)
            throws ReflectiveOperationException {
        Field field = session.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return (byte[]) field.get(session);
    }

    @Test
    void fakeVerifierAvoidsPbkdf2Derivation() throws ReflectiveOperationException {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider(username -> null);
        EnhancedAuthSession session = provider.start(context(USER));
        AuthStep step = session.next(utf8(CLIENT_FIRST));
        assertEquals(AuthStep.Status.CONTINUE, step.status());

        byte[] secret = providerSecret();
        byte[] expectedSalt = Arrays.copyOf(
                ScramCredentials.hmac(secret, "salt:" + USER), 16);
        assertEquals(Base64.getEncoder().encodeToString(expectedSalt),
                ScramTestSupport.attribute(utf8(step.data()), "s"));
        assertArrayEquals(Arrays.copyOf(ScramCredentials.hmac(secret, "stored:" + USER), 32),
                sessionBytes(session, "storedKey"));
        assertArrayEquals(Arrays.copyOf(ScramCredentials.hmac(secret, "server:" + USER), 32),
                sessionBytes(session, "serverKey"));
    }

    @Test
    void completesExchangeAndVerifiesServerSignature() {
        EnhancedAuthSession session = provider().start(context(USER));
        AuthStep serverFirstStep = startAndFirst(session);
        assertEquals(AuthStep.Status.CONTINUE, serverFirstStep.status());

        String serverFirst = utf8(serverFirstStep.data());
        assertTrue(serverFirst.startsWith("r=" + CLIENT_NONCE));
        assertTrue(serverFirst.contains(",s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"));

        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, serverFirst);
        AuthStep success = session.next(utf8(exchange.clientFinal()));

        assertEquals(AuthStep.Status.SUCCESS, success.status());
        assertEquals("v=" + exchange.serverSignature(), utf8(success.data()));
    }

    @Test
    void wrongPasswordFailsWithNotAuthorized() {
        EnhancedAuthSession session = provider().start(context(USER));
        String serverFirst = utf8(startAndFirst(session).data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                "wrong", SALT, 4096, CLIENT_FIRST, serverFirst);
        AuthStep step = session.next(utf8(exchange.clientFinal()));
        assertEquals(AuthStep.Status.FAILURE, step.status());
        assertEquals((byte) 0x87, step.reasonCode());
    }

    @Test
    void unknownUserUsesFakeVerifierAndFailsAtFinal() {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider(username -> null);
        EnhancedAuthSession session = provider.start(context(USER));
        AuthStep step = startAndFirst(session);
        assertEquals(AuthStep.Status.CONTINUE, step.status());
        String serverFirst = utf8(step.data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, serverFirst);
        assertEquals(AuthStep.Status.FAILURE,
                session.next(utf8(exchange.clientFinal())).status());
    }

    @Test
    void unknownUserSaltIsStableAcrossSessions() {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider(username -> null);
        String firstClientFirst = "n,,n=" + USER + ",r=nonce-a";
        String secondClientFirst = "n,,n=" + USER + ",r=nonce-b";
        EnhancedAuthSession session = provider.start(context(USER));
        String serverFirst = utf8(session.next(utf8(firstClientFirst)).data());
        String repeatedServerFirst = utf8(provider.start(context(USER))
                .next(utf8(secondClientFirst)).data());
        assertTrue(serverFirst.startsWith("r=nonce-a"));
        assertTrue(repeatedServerFirst.startsWith("r=nonce-b"));
        assertNotEquals(ScramTestSupport.attribute(serverFirst, "r"),
                ScramTestSupport.attribute(repeatedServerFirst, "r"));
        assertEquals(ScramTestSupport.attribute(serverFirst, "s"),
                ScramTestSupport.attribute(repeatedServerFirst, "s"));

        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, firstClientFirst, serverFirst);
        AuthStep step = session.next(utf8(exchange.clientFinal()));
        assertEquals(AuthStep.Status.FAILURE, step.status());
        assertEquals((byte) 0x87, step.reasonCode());
    }

    @Test
    void differentUnknownUsersHaveDifferentSalts() {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider(username -> null);
        String userClientFirst = "n,,n=user,r=nonce-a";
        String otherClientFirst = "n,,n=other,r=nonce-b";
        EnhancedAuthSession userSession = provider.start(context("user"));
        String userServerFirst = utf8(userSession.next(utf8(userClientFirst)).data());
        EnhancedAuthSession otherSession = provider.start(context("other"));
        String otherServerFirst = utf8(otherSession.next(utf8(otherClientFirst)).data());

        assertNotEquals(ScramTestSupport.attribute(userServerFirst, "s"),
                ScramTestSupport.attribute(otherServerFirst, "s"));

        ScramTestSupport.Exchange userExchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, userClientFirst, userServerFirst);
        ScramTestSupport.Exchange otherExchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, otherClientFirst, otherServerFirst);
        AuthStep userStep = userSession.next(utf8(userExchange.clientFinal()));
        AuthStep otherStep = otherSession.next(utf8(otherExchange.clientFinal()));
        assertEquals(AuthStep.Status.FAILURE, userStep.status());
        assertEquals((byte) 0x87, userStep.reasonCode());
        assertEquals(AuthStep.Status.FAILURE, otherStep.status());
        assertEquals((byte) 0x87, otherStep.reasonCode());
    }

    @Test
    void yChannelBindingWithoutSupportCompletesExchange() {
        String clientFirst = "y,,n=user,r=" + CLIENT_NONCE;
        EnhancedAuthSession session = provider().start(context(USER));
        String serverFirst = utf8(session.next(utf8(clientFirst)).data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, clientFirst, serverFirst, "y,,");
        assertTrue(exchange.clientFinal().startsWith("c=eSws,"));
        AuthStep success = session.next(utf8(exchange.clientFinal()));
        assertEquals(AuthStep.Status.SUCCESS, success.status());
        assertEquals("v=" + exchange.serverSignature(), utf8(success.data()));
    }

    @Test
    void usernameMismatchWithConnectUsernameFails() {
        EnhancedAuthSession session = provider().start(context("other"));
        AuthStep step = startAndFirst(session);
        assertEquals(AuthStep.Status.FAILURE, step.status());
        assertEquals((byte) 0x87, step.reasonCode());
    }

    @Test
    void channelBindingAndMalformedMessagesFail() {
        assertEquals(AuthStep.Status.FAILURE,
                provider().start(context(USER)).next(utf8("p=tls,,n=user,r=abc")).status());
        assertEquals(AuthStep.Status.FAILURE,
                provider().start(context(USER)).next(utf8("n,,n=user")).status());
        assertEquals(AuthStep.Status.FAILURE,
                provider().start(context(USER)).next(utf8("n,,n=user,r=abc,x=1")).status());
        assertEquals(AuthStep.Status.FAILURE,
                provider().start(context(USER)).next(new byte[]{(byte) 0xFF}).status());
    }

    @Test
    void proofNonceMismatchFails() {
        EnhancedAuthSession session = provider().start(context(USER));
        String serverFirst = utf8(startAndFirst(session).data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, serverFirst);
        String tampered = exchange.clientFinal().replace(
                "r=" + ScramTestSupport.attribute(serverFirst, "r"), "r=wrong-nonce");
        assertEquals(AuthStep.Status.FAILURE, session.next(utf8(tampered)).status());
    }

    @Test
    void sessionRejectsCallAfterSuccess() {
        EnhancedAuthSession session = provider().start(context(USER));
        String serverFirst = utf8(startAndFirst(session).data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, serverFirst);
        assertEquals(AuthStep.Status.SUCCESS, session.next(utf8(exchange.clientFinal())).status());
        assertEquals(AuthStep.Status.FAILURE, session.next(utf8(exchange.clientFinal())).status());
    }

    @Test
    void emptyStoreStillContinuesWithFakeVerifier() {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider();
        EnhancedAuthSession session = provider.start(context(USER));
        AuthStep step = startAndFirst(session);
        assertEquals(AuthStep.Status.CONTINUE, step.status());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, utf8(step.data()));
        assertEquals(AuthStep.Status.FAILURE, session.next(utf8(exchange.clientFinal())).status());
    }

    @Test
    void scramRequiresOffload() {
        assertTrue(provider().requiresOffload());
    }
}
