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
    void saltAndKeysAreDefensivelyCopied() {
        byte[] salt = SALT.clone();
        ScramCredential credential = ScramCredentials.fromPassword("user", "pencil", salt, 4096);
        salt[0] = 0;
        assertArrayEquals(SALT, credential.salt());
        byte[] accessor = credential.salt();
        accessor[0] = 0;
        assertArrayEquals(SALT, credential.salt());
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
    }
}
