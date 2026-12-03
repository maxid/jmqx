package plus.jmqx.broker.concurrent;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.metrics.MetricsManager;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OffloadExecutor 池指标与故障注入测试。
 */
class OffloadExecutorMetricsTest {

    /**
     * 慢任务超时、队列满拒绝、队列深度都应通过 MetricsManager 可见。
     *
     * @throws Exception 测试异常
     */
    @Test
    void recordsQueueDepthTimeoutAndRejection() throws Exception {
        RecordingMetrics metrics = new RecordingMetrics();
        OffloadExecutor executor = new OffloadExecutor(
                "test", "ns", 50, 1, 1, 1, 1, "test_queue_full", metrics);

        CompletableFuture<String> timedOut = executor.supply(
                () -> { sleep(500); return "slow"; }, "fallback", "slow");
        CompletableFuture<String> queued = executor.supply(
                () -> "queued", "fallback", "queued");
        CompletableFuture<String> rejected = executor.supply(
                () -> "rejected", "fallback", "rejected");

        assertEquals("fallback", timedOut.get(2, TimeUnit.SECONDS));
        assertEquals("fallback", rejected.get(1, TimeUnit.SECONDS));
        // 排队任务在慢任务之后才能执行，50ms 超时先到，因此同样返回 fallback。
        assertEquals("fallback", queued.get(2, TimeUnit.SECONDS));

        assertTrue(metrics.maxQueueDepth.get() >= 1, "queue depth should be sampled and > 0");
        assertTrue(metrics.maxRejected.get() >= 1, "rejected total should be recorded");
        assertTrue(metrics.maxTimeout.get() >= 1, "timeout total should be recorded");
        assertTrue(metrics.dropped.get() >= 1, "queue-full drop should be recorded");
    }

    /**
     * shutdown 后提交任务应走拒绝路径并返回 fallback，而不是抛异常。
     *
     * @throws Exception 测试异常
     */
    @Test
    void shutdownRejectsNewTasksWithFallback() throws Exception {
        OffloadExecutor executor = new OffloadExecutor(
                "test", "ns", 100, 1, 10, 1, 10, "test_queue_full", new RecordingMetrics());
        CompletableFuture<String> accepted = executor.supply(
                () -> "accepted", "fallback", "accepted");
        assertEquals("accepted", accepted.get(1, TimeUnit.SECONDS));

        executor.shutdown();

        CompletableFuture<String> rejected = executor.supply(
                () -> "rejected", "fallback", "rejected");
        assertEquals("fallback", rejected.get(1, TimeUnit.SECONDS));
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 记录指标的测试实现。
     */
    static final class RecordingMetrics implements MetricsManager {
        final AtomicInteger maxQueueDepth = new AtomicInteger();
        final AtomicLong    maxRejected   = new AtomicLong();
        final AtomicLong    maxTimeout    = new AtomicLong();
        final AtomicInteger dropped       = new AtomicInteger();

        @Override
        public void recordPoolMetrics(String poolName, int queueDepth, int activeThreads,
                                      long rejectedTotal, long timeoutTotal) {
            maxQueueDepth.accumulateAndGet(queueDepth, Math::max);
            maxRejected.accumulateAndGet(rejectedTotal, Math::max);
            maxTimeout.accumulateAndGet(timeoutTotal, Math::max);
        }

        @Override
        public void recordDroppedMessage(String reason) {
            dropped.incrementAndGet();
        }
    }
}
