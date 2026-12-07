package plus.jmqx.broker.auth.enhanced;

import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.concurrent.OffloadExecutor;
import plus.jmqx.broker.config.Configuration;

import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * 阻塞型 Provider 的卸载执行器；复用认证线程池配置，独立线程名与队列指标。
 *
 * @author maxid
 * @since 2026/12/6
 */
@Slf4j
public final class EnhancedAuthExecutor {

    private static final int DEFAULT_THREADS = Math.max(Runtime.getRuntime().availableProcessors() * 4, 16);
    private static final int DEFAULT_QUEUE = 200000;

    private final OffloadExecutor offloadExecutor;

    /**
     * @param config         配置
     * @param timeoutSeconds 单轮超时（秒），用于卸载任务兜底
     */
    public EnhancedAuthExecutor(Configuration config, int timeoutSeconds) {
        Integer configuredThreads = config.getAuthThreadSize();
        Integer configuredQueue = config.getAuthQueueSize();
        this.offloadExecutor = new OffloadExecutor("enhanced-auth",
                config.getClusterConfig().getNamespace(),
                Math.max(timeoutSeconds * 1000L + 1000L, 1000L),
                configuredThreads == null ? DEFAULT_THREADS : Math.max(configuredThreads, 1),
                configuredQueue == null ? DEFAULT_QUEUE : Math.max(configuredQueue, 1),
                DEFAULT_THREADS, DEFAULT_QUEUE, "enhanced_auth_queue_full");
    }

    /**
     * 按需卸载执行，并把结果回投。
     *
     * @param offload  是否卸载
     * @param task     Provider 调用
     * @param callback 结果回调
     */
    public void execute(boolean offload, Supplier<AuthStep> task, Consumer<AuthStep> callback) {
        Supplier<AuthStep> safe = () -> {
            try {
                return task.get();
            } catch (IllegalArgumentException e) {
                log.warn("enhanced auth provider rejected input: {}", e.getClass().getName());
                return AuthStep.failure((byte) 0x81);
            } catch (RuntimeException e) {
                log.warn("enhanced auth provider failed: {}", e.getClass().getName());
                return AuthStep.failure((byte) 0x87);
            }
        };
        if (!offload) {
            callback.accept(safe.get());
            return;
        }
        offloadExecutor.supply(safe, AuthStep.failure((byte) 0x87), "enhanced-auth")
                .thenAccept(callback);
    }

    /**
     * 释放线程池。
     */
    public void shutdown() {
        offloadExecutor.shutdown();
    }
}
