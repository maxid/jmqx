package plus.jmqx.broker.auth.enhanced;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EnhancedAuthRegistryTest {

    static EnhancedAuthProvider provider(String method) {
        return new EnhancedAuthProvider() {
            @Override
            public String method() {
                return method;
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.failure((byte) 0x87);
            }
        };
    }

    @Test
    void findsProviderByMethod() {
        EnhancedAuthProvider p = provider("M1");
        EnhancedAuthRegistry registry = new EnhancedAuthRegistry(List.of(p));
        assertSame(p, registry.find("M1"));
        assertNull(registry.find("m1"));
        assertEquals(List.of("M1"), List.copyOf(registry.methods()));
    }

    @Test
    void nullCollectionYieldsEmptyRegistry() {
        EnhancedAuthRegistry registry = new EnhancedAuthRegistry(null);
        assertNull(registry.find("M"));
        assertEquals(0, registry.methods().size());
    }

    @Test
    void duplicateOrBlankMethodFailsFast() {
        assertThrows(IllegalStateException.class,
                () -> new EnhancedAuthRegistry(List.of(provider("M"), provider("M"))));
        assertThrows(IllegalArgumentException.class,
                () -> new EnhancedAuthRegistry(List.of(provider(" "))));
        assertThrows(IllegalArgumentException.class,
                () -> new EnhancedAuthRegistry(List.of(provider(null))));
    }

    @Test
    void findNullMethodReturnsNull() {
        EnhancedAuthRegistry registry = new EnhancedAuthRegistry(List.of(provider("M")));
        assertNull(registry.find(null));
    }

    @Test
    void nullProviderElementFailsFast() {
        assertThrows(NullPointerException.class,
                () -> new EnhancedAuthRegistry(Arrays.asList(provider("M"), null)));
    }

    @Test
    void methodsPreserveInsertionOrder() {
        EnhancedAuthRegistry registry = new EnhancedAuthRegistry(List.of(provider("A"), provider("B")));
        assertEquals(List.of("A", "B"), List.copyOf(registry.methods()));
    }
}
