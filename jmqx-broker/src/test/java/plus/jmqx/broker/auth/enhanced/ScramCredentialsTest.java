package plus.jmqx.broker.auth.enhanced;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.impl.InMemoryScramCredentialStore;

import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ScramCredentialsTest {

    private static final byte[] SALT = Base64.getDecoder().decode("W22ZaJ0SNY7soEsUEjb6gQ==");

    @Test
    void derivesVerifierFromPasswordDeterministically() {
        ScramCredential first = ScramCredentials.fromPassword("user", "pencil", SALT, 4096);
        ScramCredential second = ScramCredentials.fromPassword("user", "pencil", SALT, 4096);
        assertArrayEquals(first.storedKey(), second.storedKey());
        assertArrayEquals(first.serverKey(), second.serverKey());
        assertEquals(4096, first.iterations());
        assertArrayEquals(SALT, first.salt());
        assertEquals(32, first.storedKey().length);
        assertEquals(32, first.serverKey().length);
    }

    @Test
    void derivesKnownAnswerFromRfc7677() {
        ScramCredential credential = ScramCredentials.fromPassword("user", "pencil", SALT, 4096);
        assertEquals("WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=",
                ScramCredentials.base64(credential.storedKey()));
        assertEquals("wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=",
                ScramCredentials.base64(credential.serverKey()));
    }

    @Test
    void saltAndKeysAreDefensivelyCopied() {
        byte[] salt = SALT.clone();
        ScramCredential seed = ScramCredentials.fromPassword("user", "pencil", SALT, 4096);
        byte[] storedKey = seed.storedKey();
        byte[] serverKey = seed.serverKey();
        ScramCredential credential = new ScramCredential(salt, 4096, storedKey, serverKey);

        salt[0] = 0;
        storedKey[0] = 0;
        serverKey[0] = 0;
        assertArrayEquals(SALT, credential.salt());
        assertArrayEquals(seed.storedKey(), credential.storedKey());
        assertArrayEquals(seed.serverKey(), credential.serverKey());

        credential.salt()[0] = 0;
        credential.storedKey()[0] = 0;
        credential.serverKey()[0] = 0;
        assertArrayEquals(SALT, credential.salt());
        assertArrayEquals(seed.storedKey(), credential.storedKey());
        assertArrayEquals(seed.serverKey(), credential.serverKey());
    }

    @Test
    void rejectsWeakOrMalformedCredential() {
        assertThrows(IllegalArgumentException.class,
                () -> new ScramCredential(new byte[15], 4096, new byte[32], new byte[32]));
        assertThrows(IllegalArgumentException.class,
                () -> new ScramCredential(new byte[16], 4095, new byte[32], new byte[32]));
        assertThrows(IllegalArgumentException.class,
                () -> new ScramCredential(new byte[16], 4096, new byte[31], new byte[32]));
        assertThrows(IllegalArgumentException.class,
                () -> new ScramCredential(new byte[16], 4096, new byte[32], new byte[31]));
    }

    @Test
    void inMemoryStoreReturnsRegisteredCredential() {
        InMemoryScramCredentialStore store = new InMemoryScramCredentialStore();
        ScramCredential credential = ScramCredentials.fromPassword("u", "p", SALT, 4096);
        assertNull(store.lookup("u"));
        assertNull(store.lookup(null));
        store.put("u", credential);
        assertSame(credential, store.lookup("u"));
        store.remove("u");
        assertNull(store.lookup("u"));
        store.remove(null);
    }
}
