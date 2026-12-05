package plus.jmqx.broker.mqtt.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessageExpiryTest {

    @Test
    void absentIntervalNeverExpires() {
        assertNull(MessageExpiry.expiryAt(null, 1000L));
        assertNull(MessageExpiry.remainingSeconds(null, 5000L));
        assertFalse(MessageExpiry.expired(null, 5000L));
    }

    @Test
    void zeroIntervalExpiresImmediately() {
        Long expiryAt = MessageExpiry.expiryAt(0, 1000L);
        assertEquals(1000L, expiryAt);
        assertTrue(MessageExpiry.expired(expiryAt, 1000L));
        assertEquals(0L, MessageExpiry.remainingSeconds(expiryAt, 1000L));
    }

    @Test
    void remainingSecondsRoundsUpAndClampsToZero() {
        Long expiryAt = MessageExpiry.expiryAt(2, 1000L);
        assertEquals(2L, MessageExpiry.remainingSeconds(expiryAt, 1001L));
        assertEquals(1L, MessageExpiry.remainingSeconds(expiryAt, 2500L));
        assertEquals(0L, MessageExpiry.remainingSeconds(expiryAt, 3000L));
        assertTrue(MessageExpiry.expired(expiryAt, 3000L));
    }

    @Test
    void unsignedIntervalIsSupported() {
        Long expiryAt = MessageExpiry.expiryAt(0xFFFF_FFFF, 0L);
        assertEquals(0xFFFF_FFFFL * 1000L, expiryAt);
    }
}
