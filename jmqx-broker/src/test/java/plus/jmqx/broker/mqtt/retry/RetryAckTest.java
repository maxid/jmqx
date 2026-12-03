package plus.jmqx.broker.mqtt.retry;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RetryAckTest {

    @Test
    void stopDoesNotRunExhaustionCallback() throws Exception {
        AtomicInteger exhausted = new AtomicInteger();
        AtomicInteger cleaned = new AtomicInteger();
        RetryAck ack = ack(exhausted, cleaned);
        ack.stop();
        ack.run(null);
        assertEquals(0, exhausted.get());
        assertEquals(1, cleaned.get());
    }

    @Test
    void exhaustionRunsBothCallbacksOnce() throws Exception {
        AtomicInteger exhausted = new AtomicInteger();
        AtomicInteger cleaned = new AtomicInteger();
        RetryAck ack = ack(exhausted, cleaned);
        ack.run(null); // retry
        ack.run(null); // maxRetrySize=1 -> exhausted
        assertEquals(1, exhausted.get());
        assertEquals(1, cleaned.get());
    }

    private static RetryAck ack(AtomicInteger exhausted, AtomicInteger cleaned) {
        return new RetryAck(1L, 1, 1, () -> { }, new AckManager() {
            public void addAck(Ack ack) { }
            public Ack getAck(Long id) { return null; }
            public void deleteAck(Long id) { }
        }, cleaned::incrementAndGet, exhausted::incrementAndGet);
    }
}
