package plus.jmqx.broker.auth.enhanced;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class AuthStepTest {

    @Test
    void continueAndSuccessCarryDataWithoutReasonCode() {
        AuthStep step = AuthStep.cont(new byte[]{1, 2});
        assertEquals(AuthStep.Status.CONTINUE, step.status());
        assertArrayEquals(new byte[]{1, 2}, step.data());
        assertEquals(0, step.reasonCode());

        AuthStep success = AuthStep.success(new byte[]{3});
        assertEquals(AuthStep.Status.SUCCESS, success.status());
        assertArrayEquals(new byte[]{3}, success.data());
        assertEquals(0, success.reasonCode());
    }

    @Test
    void failureAllowsOnlyMalformedAndNotAuthorized() {
        assertEquals((byte) 0x81, AuthStep.failure((byte) 0x81).reasonCode());
        assertEquals((byte) 0x87, AuthStep.failure((byte) 0x87).reasonCode());
        assertEquals((byte) 0x87, AuthStep.failure((byte) 0x00).reasonCode());
        assertEquals((byte) 0x87, AuthStep.failure((byte) 0x50).reasonCode());
    }

    @Test
    void dataIsDefensivelyCopied() {
        byte[] data = {1};
        AuthStep step = AuthStep.cont(data);
        data[0] = 9;
        assertArrayEquals(new byte[]{1}, step.data());
    }

    @Test
    void accessorAlsoClonesReturnedData() {
        AuthStep step = AuthStep.cont(new byte[]{1, 2});
        byte[] first = step.data();
        first[0] = 9;
        assertArrayEquals(new byte[]{1, 2}, step.data());
    }

    @Test
    void nullDataBecomesEmptyArray() {
        assertArrayEquals(new byte[0], AuthStep.cont(null).data());
        assertArrayEquals(new byte[0], AuthStep.success(null).data());
    }

    @Test
    void failureAlwaysCarriesEmptyData() {
        assertArrayEquals(new byte[0], AuthStep.failure(AuthStep.MALFORMED_PACKET).data());
        assertArrayEquals(new byte[0], AuthStep.failure(AuthStep.NOT_AUTHORIZED).data());
        assertArrayEquals(new byte[0], AuthStep.failure((byte) 0x00).data());
    }

    @Test
    void exposesReasonCodeConstants() {
        assertEquals((byte) 0x81, AuthStep.MALFORMED_PACKET);
        assertEquals((byte) 0x87, AuthStep.NOT_AUTHORIZED);
    }
}
