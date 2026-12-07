package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.auth.enhanced.ScramCredentials;
import plus.jmqx.broker.auth.enhanced.impl.InMemoryScramCredentialStore;
import plus.jmqx.broker.auth.enhanced.impl.ScramSha256AuthProvider;
import plus.jmqx.broker.support.RawMqttClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

import static org.junit.jupiter.api.Assertions.assertTrue;

@Slf4j
@EnabledIfSystemProperty(named = "jmqx.enhanced.auth.stress", matches = "true")
@Timeout(900)
class EnhancedAuthStressTest {

    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final String USER = "stress-user";
    private static final String PASSWORD = "stress-password";
    private static final byte[] SALT = Base64.getDecoder().decode("W22ZaJ0SNY7soEsUEjb6gQ==");

    @Test
    void sustainedScramHandshakeAndReauth() throws Exception {
        int durationSeconds = Math.max(1,
                Integer.getInteger("jmqx.stress.auth.durationSeconds", 600));
        int threads = Math.max(1, Integer.getInteger("jmqx.stress.auth.threads", 4));
        int reauths = Math.max(1, Integer.getInteger("jmqx.stress.auth.reauths", 10));
        double maxFailureRate = Double.parseDouble(
                System.getProperty("jmqx.stress.auth.maxFailureRate", "0.01"));

        int port = randomPort();
        MqttConfiguration config = config(port);
        InMemoryScramCredentialStore store = new InMemoryScramCredentialStore();
        store.put(USER, ScramCredentials.fromPassword(USER, PASSWORD, SALT, 4096));
        Bootstrap bootstrap = new Bootstrap(config, null, null, null,
                List.of(new ScramSha256AuthProvider(store)));
        boolean started = false;
        try {
            bootstrap.start().block(Duration.ofSeconds(5));
            started = true;
        } finally {
            if (!started) {
                bootstrap.shutdown();
            }
        }

        StressStats stats = new StressStats();
        ExecutorService workers = Executors.newFixedThreadPool(threads, r -> {
            Thread t = new Thread(r, "enhanced-auth-stress");
            t.setDaemon(true);
            return t;
        });
        CountDownLatch done = new CountDownLatch(threads);
        long startedAt = System.nanoTime();
        long deadline = startedAt + TimeUnit.SECONDS.toNanos(durationSeconds);
        long cpuStart = processCpuNanos();
        long heapStart = usedHeapBytes();

        try {
            for (int i = 0; i < threads; i++) {
                int worker = i;
                workers.submit(() -> {
                    try {
                        long seq = 0;
                        while (System.nanoTime() < deadline) {
                            oneExchange(port, worker, seq++, reauths, stats);
                        }
                    } finally {
                        done.countDown();
                    }
                });
            }
            while (!done.await(10, TimeUnit.SECONDS)) {
                logProgress(stats, startedAt);
            }
        } finally {
            workers.shutdownNow();
            try {
                if (!workers.awaitTermination(10, TimeUnit.SECONDS)) {
                    log.warn("enhanced auth stress workers did not terminate within 10s");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            boolean healthy = probe(port);
            long elapsedNanos = System.nanoTime() - startedAt;
            logSummary(stats, elapsedNanos, threads, reauths, cpuStart, heapStart, healthy);
            bootstrap.shutdown();

            long attempts = stats.attempts.get();
            long failures = stats.failures.get();
            assertTrue(attempts > 0, "no handshakes attempted");
            assertTrue(healthy, "broker failed probe after stress");
            double failureRate = (double) failures / attempts;
            assertTrue(failureRate <= maxFailureRate,
                    "failure rate " + failureRate + " exceeds " + maxFailureRate);

            long reauthAttempts = stats.reauthAttempts.get();
            long reauthFailures = stats.reauthFailures.get();
            assertTrue(reauthAttempts > 0, "no reauth attempted");
            assertTrue(stats.reauthSuccesses.get() > 0, "no reauth succeeded");
            double reauthFailureRate = (double) reauthFailures / reauthAttempts;
            assertTrue(reauthFailureRate <= maxFailureRate,
                    "reauth failure rate " + reauthFailureRate + " exceeds " + maxFailureRate);
        }
    }

    private static void oneExchange(int port, int worker, long seq, int reauths,
                                    StressStats stats) {
        String clientId = "auth-stress-" + worker + "-" + seq;
        RawMqttClient client = new RawMqttClient(port);
        stats.attempts.incrementAndGet();

        // CONNECT 阶段：open + 完整 SCRAM 握手；异常只计入 CONNECT failures
        boolean connected;
        try {
            client.open();
            connected = connectHandshake(client, clientId, worker, seq, stats);
        } catch (RuntimeException e) {
            stats.failures.incrementAndGet();
            log.debug("enhanced auth stress connect failed: worker={}, seq={}, error={}",
                    worker, seq, e.toString());
            client.close();
            return;
        }
        if (!connected) {
            stats.failures.incrementAndGet();
            client.close();
            return;
        }

        try {
            stats.successes.incrementAndGet();
            reauthenticate(client, worker, seq, reauths, stats);
            // 连接即将关闭，DISCONNECT 失败不影响统计
            try {
                client.disconnect((byte) 0x00);
            } catch (RuntimeException e) {
                log.debug("enhanced auth stress disconnect failed: worker={}, seq={}, error={}",
                        worker, seq, e.toString());
            }
        } finally {
            client.close();
        }
    }

    /**
     * 完成 CONNECT → AUTH 0x18 → AUTH 0x18 → CONNACK 握手。
     *
     * @return true 表示 CONNACK 已接受
     */
    private static boolean connectHandshake(RawMqttClient client, String clientId,
                                            int worker, long seq, StressStats stats) {
        String clientFirst = ScramTestClient.clientFirst(USER, nonce(worker, seq, "c"));
        long start = System.nanoTime();
        client.sendConnect(MqttVersion.MQTT_5, clientId, USER, true, 0, null,
                auth(clientFirst));
        MqttMessage serverFirst = client.awaitAuth(WAIT);
        if (serverFirst == null) {
            return false;
        }
        String clientFinal = ScramTestClient.clientFinal(clientFirst, authData(serverFirst),
                PASSWORD, SALT, 4096);
        client.sendAuth((byte) 0x18, auth(clientFinal));
        MqttConnAckMessage ack = client.awaitConnAck(WAIT);
        if (ack == null || ack.variableHeader().connectReturnCode()
                != MqttConnectReturnCode.CONNECTION_ACCEPTED) {
            return false;
        }
        stats.connectLatency.record(System.nanoTime() - start);
        return true;
    }

    /**
     * 同一连接上执行 AUTH 0x19 → 0x18 → 0x18 → AUTH 0x00 重认证。
     * 异常只计一次 reauthFailures，不计入 CONNECT failures。
     */
    private static void reauthenticate(RawMqttClient client, int worker, long seq,
                                       int reauths, StressStats stats) {
        try {
            for (int i = 0; i < reauths; i++) {
                stats.reauthAttempts.incrementAndGet();
                long reauthStart = System.nanoTime();
                String reauthFirst = ScramTestClient.clientFirst(USER,
                        nonce(worker, seq, "r" + i));
                client.sendAuth((byte) 0x19, auth(reauthFirst));
                MqttMessage reauthServerFirst = client.awaitAuth(WAIT);
                if (reauthServerFirst == null) {
                    stats.reauthFailures.incrementAndGet();
                    break;
                }
                String reauthFinal = ScramTestClient.clientFinal(reauthFirst,
                        authData(reauthServerFirst), PASSWORD, SALT, 4096);
                client.sendAuth((byte) 0x18, auth(reauthFinal));
                MqttMessage success = client.awaitAuth(WAIT);
                if (success == null || reason(success) != 0x00) {
                    stats.reauthFailures.incrementAndGet();
                    break;
                }
                stats.reauthLatency.record(System.nanoTime() - reauthStart);
                stats.reauthSuccesses.incrementAndGet();
            }
        } catch (RuntimeException e) {
            stats.reauthFailures.incrementAndGet();
            log.debug("enhanced auth stress reauth failed: worker={}, seq={}, error={}",
                    worker, seq, e.toString());
        }
    }

    private static boolean probe(int port) {
        RawMqttClient client = new RawMqttClient(port);
        try {
            client.open();
            String first = ScramTestClient.clientFirst(USER, "probe-" + UUID.randomUUID());
            client.sendConnect(MqttVersion.MQTT_5, "auth-stress-probe", USER, true, 0, null,
                    auth(first));
            MqttMessage serverFirst = client.awaitAuth(WAIT);
            if (serverFirst == null) {
                return false;
            }
            client.sendAuth((byte) 0x18, auth(ScramTestClient.clientFinal(first,
                    authData(serverFirst), PASSWORD, SALT, 4096)));
            MqttConnAckMessage ack = client.awaitConnAck(WAIT);
            return ack != null && ack.variableHeader().connectReturnCode()
                    == MqttConnectReturnCode.CONNECTION_ACCEPTED;
        } catch (RuntimeException e) {
            return false;
        } finally {
            client.close();
        }
    }

    private static MqttProperties auth(String data) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(),
                ScramSha256AuthProvider.METHOD));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(),
                data.getBytes(StandardCharsets.UTF_8)));
        return properties;
    }

    private static String authData(MqttMessage message) {
        if (!(message.variableHeader() instanceof MqttReasonCodeAndPropertiesVariableHeader header)) {
            throw new IllegalArgumentException("not AUTH");
        }
        MqttProperties.MqttProperty<?> property = header.properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value());
        if (property == null) {
            throw new IllegalArgumentException("missing auth data");
        }
        return ScramTestClient.utf8((byte[]) property.value());
    }

    private static byte reason(MqttMessage message) {
        return ((MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader()).reasonCode();
    }

    private static String nonce(int worker, long seq, String suffix) {
        return "n-" + worker + "-" + seq + "-" + suffix + "-" + System.nanoTime();
    }

    private static void logProgress(StressStats stats, long startedAt) {
        double elapsed = (System.nanoTime() - startedAt) / 1_000_000_000.0;
        log.info("enhanced auth stress progress: elapsed={}s, attempts={}, success={}, "
                        + "failure={}, rate={}/s, reauthSuccess={}, reauthFailure={}",
                String.format("%.0f", elapsed), stats.attempts.get(), stats.successes.get(),
                stats.failures.get(), String.format("%.1f", stats.successes.get() / Math.max(elapsed, 0.001)),
                stats.reauthSuccesses.get(), stats.reauthFailures.get());
    }

    private static void logSummary(StressStats stats, long elapsedNanos, int threads, int reauths,
                                   long cpuStart, long heapStart, boolean healthy) {
        double elapsed = elapsedNanos / 1_000_000_000.0;
        long attempts = stats.attempts.get();
        long successes = stats.successes.get();
        long failures = stats.failures.get();
        double successRate = attempts == 0 ? 0.0 : (double) successes / attempts;
        long cpuEnd = processCpuNanos();
        long heapEnd = usedHeapBytes();
        log.info("enhanced auth stress result: duration={}s, threads={}, reauthPerConn={}, "
                        + "attempts={}, success={}, failure={}, successRate={}, rate={}/s, "
                        + "connect p50={}ms p99={}ms, reauthAttempts={}, reauthSuccess={}, "
                        + "reauthFailure={}, reauth p50={}ms p99={}ms, processCpu={}s, "
                        + "heapDelta={}MB, heapEnd={}MB, probeHealthy={}, completed=true",
                String.format("%.0f", elapsed), threads, reauths, attempts, successes,
                failures, String.format("%.4f", successRate),
                String.format("%.1f", successes / Math.max(elapsed, 0.001)),
                stats.connectLatency.percentile(0.50), stats.connectLatency.percentile(0.99),
                stats.reauthAttempts.get(), stats.reauthSuccesses.get(), stats.reauthFailures.get(),
                stats.reauthLatency.percentile(0.50), stats.reauthLatency.percentile(0.99),
                String.format("%.1f", (cpuEnd - cpuStart) / 1_000_000_000.0),
                (heapEnd - heapStart) / (1024 * 1024), heapEnd / (1024 * 1024), healthy);
    }

    private static long processCpuNanos() {
        java.lang.management.OperatingSystemMXBean os = java.lang.management.ManagementFactory
                .getOperatingSystemMXBean();
        if (os instanceof com.sun.management.OperatingSystemMXBean sun) {
            return sun.getProcessCpuTime();
        }
        return 0L;
    }

    private static long usedHeapBytes() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    private static int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static MqttConfiguration config(int port) {
        MqttConfiguration config = new MqttConfiguration();
        config.setSslEnable(false);
        config.setWiretap(false);
        config.setPort(port);
        config.setSecurePort(-1);
        config.setWebsocketPort(-1);
        config.setWebsocketSecurePort(-1);
        config.getClusterConfig().setNamespace("jmqx-auth-stress-" + UUID.randomUUID());
        return config;
    }

    private static final class StressStats {
        private final AtomicLong attempts = new AtomicLong();
        private final AtomicLong successes = new AtomicLong();
        private final AtomicLong failures = new AtomicLong();
        private final AtomicLong reauthAttempts = new AtomicLong();
        private final AtomicLong reauthSuccesses = new AtomicLong();
        private final AtomicLong reauthFailures = new AtomicLong();
        private final LatencyHistogram connectLatency = new LatencyHistogram();
        private final LatencyHistogram reauthLatency = new LatencyHistogram();
    }

    /**
     * 毫秒直方图（0..10000ms），用于 p50/p99 统计且避免保存全部样本。
     * 近似百分位，并发记录期允许轻微偏差；10000ms 为 clamp 上限。
     */
    private static final class LatencyHistogram {
        private static final int MAX_MS = 10_000;
        private final AtomicLongArray buckets = new AtomicLongArray(MAX_MS + 1);
        private final AtomicLong count = new AtomicLong();

        private void record(long nanos) {
            int index = (int) Math.min(TimeUnit.NANOSECONDS.toMillis(nanos), MAX_MS);
            buckets.incrementAndGet(index);
            count.incrementAndGet();
        }

        private long percentile(double percentile) {
            long total = count.get();
            if (total == 0) {
                return 0L;
            }
            long target = (long) Math.ceil(total * percentile);
            long cumulative = 0;
            for (int i = 0; i <= MAX_MS; i++) {
                cumulative += buckets.get(i);
                if (cumulative >= target) {
                    return i;
                }
            }
            return MAX_MS;
        }
    }
}
