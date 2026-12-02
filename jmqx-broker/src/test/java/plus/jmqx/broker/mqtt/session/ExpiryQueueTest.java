package plus.jmqx.broker.mqtt.session;

import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExpiryQueueTest {

    private ExpiryQueue queue(int maxPerTick) {
        return new ExpiryQueue(1000L, maxPerTick, Schedulers.newSingle("test-expiry", true), false);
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
    void cancellingWillDoesNotCancelSessionExpiry() {
        ExpiryQueue queue = queue(100);
        AtomicInteger sessionRuns = new AtomicInteger();
        AtomicInteger willRuns = new AtomicInteger();
        queue.schedule("c1", ExpiryQueue.TaskType.SESSION_EXPIRY, 1000L, sessionRuns::incrementAndGet);
        queue.schedule("c1", ExpiryQueue.TaskType.WILL, 1000L, willRuns::incrementAndGet);
        queue.cancel("c1", ExpiryQueue.TaskType.WILL);
        queue.sweepOnce(1500L);
        assertEquals(1, sessionRuns.get());
        assertEquals(0, willRuns.get());
        queue.dispose();
    }

    @Test
    void taskFailureDoesNotStopSubsequentTasks() {
        ExpiryQueue queue = queue(100);
        AtomicInteger runs = new AtomicInteger();
        queue.schedule("bad", ExpiryQueue.TaskType.SESSION_EXPIRY, 1000L,
                () -> {
                    throw new RuntimeException("boom");
                });
        queue.schedule("good", ExpiryQueue.TaskType.SESSION_EXPIRY, 1000L, runs::incrementAndGet);
        queue.sweepOnce(1500L);
        assertEquals(1, runs.get());
        queue.dispose();
    }

    @Test
    void doesNotRunBeforeExactDeadline() {
        ExpiryQueue queue = queue(100);
        AtomicInteger runs = new AtomicInteger();
        queue.schedule("c1", ExpiryQueue.TaskType.SESSION_EXPIRY, 1500L, runs::incrementAndGet);
        queue.sweepOnce(1100L);
        assertEquals(0, runs.get());
        queue.sweepOnce(1500L);
        assertEquals(1, runs.get());
        queue.dispose();
    }

    @Test
    void concurrentScheduleAndCancelLeavesNoResidue() throws Exception {
        ExpiryQueue queue = queue(1000);
        AtomicInteger runs = new AtomicInteger();
        int producers = 4;
        int loops = 200;
        ExecutorService pool = Executors.newFixedThreadPool(producers + 1);
        CountDownLatch start = new CountDownLatch(1);
        AtomicBoolean stop = new AtomicBoolean(false);
        try {
            Future<?>[] scheduling = new Future<?>[producers];
            for (int p = 0; p < producers; p++) {
                scheduling[p] = pool.submit(() -> {
                    await(start);
                    for (int i = 0; i < loops; i++) {
                        String key = "c" + (i % 8);
                        ExpiryQueue.TaskType type = (i % 2 == 0)
                                ? ExpiryQueue.TaskType.SESSION_EXPIRY
                                : ExpiryQueue.TaskType.WILL;
                        queue.schedule(key, type, 0L, runs::incrementAndGet);
                        if (i % 3 == 0) {
                            queue.cancel(key, ExpiryQueue.TaskType.WILL);
                        }
                    }
                });
            }
            Future<?> sweeping = pool.submit(() -> {
                await(start);
                while (!stop.get()) {
                    queue.sweepOnce(Long.MAX_VALUE);
                }
            });
            start.countDown();
            for (Future<?> future : scheduling) {
                future.get(10, TimeUnit.SECONDS);
            }
            stop.set(true);
            sweeping.get(10, TimeUnit.SECONDS);
        } finally {
            stop.set(true);
            pool.shutdownNow();
        }
        queue.schedule("final", ExpiryQueue.TaskType.SESSION_EXPIRY, 0L, runs::incrementAndGet);
        queue.sweepOnce(Long.MAX_VALUE);
        assertEquals(0, queue.taskCount());
        assertEquals(0, queue.bucketCount());
        assertTrue(runs.get() > 0);
        queue.dispose();
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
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
