package plus.jmqx.broker.mqtt.session;

import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExpiryQueueTest {

    private ExpiryQueue queue(int maxPerTick) {
        return new ExpiryQueue(1000L, maxPerTick, Schedulers.newSingle("test-expiry"), false);
    }

    @Test
    void schedulesAndCancelsByKeyAndType() {
        ExpiryQueue queue = queue(100);
        AtomicInteger runs = new AtomicInteger();
        queue.schedule("c1", ExpiryQueue.TaskType.WILL, 2000L, runs::incrementAndGet);
        queue.cancel("c1", ExpiryQueue.TaskType.WILL);
        queue.sweepOnce(3000L);
        assertEquals(0, runs.get());
        queue.dispose();
    }

    @Test
    void sameKeyAndTypeReplacesOldTask() {
        ExpiryQueue queue = queue(100);
        AtomicInteger runs = new AtomicInteger();
        queue.schedule("c1", ExpiryQueue.TaskType.SESSION_EXPIRY, 1000L, () -> runs.addAndGet(1));
        queue.schedule("c1", ExpiryQueue.TaskType.SESSION_EXPIRY, 2000L, () -> runs.addAndGet(10));
        queue.sweepOnce(1500L);
        assertEquals(0, runs.get());
        queue.sweepOnce(2500L);
        assertEquals(10, runs.get());
        queue.dispose();
    }

    @Test
    void limitsTasksPerTickAndLeavesRemainder() {
        ExpiryQueue queue = queue(2);
        AtomicInteger runs = new AtomicInteger();
        for (int i = 0; i < 5; i++) {
            queue.schedule("c" + i, ExpiryQueue.TaskType.SESSION_EXPIRY, 1000L, runs::incrementAndGet);
        }
        queue.sweepOnce(1500L);
        assertEquals(2, runs.get());
        queue.sweepOnce(1500L);
        assertEquals(4, runs.get());
        queue.sweepOnce(1500L);
        assertEquals(5, runs.get());
        queue.dispose();
    }

    @Test
    void disposeIsIdempotentAndReportsDisposed() {
        ExpiryQueue queue = queue(100);
        queue.dispose();
        assertTrue(queue.isDisposed());
        queue.dispose();
        assertTrue(queue.isDisposed());
    }
}
