package plus.jmqx.broker.mqtt.session;

import lombok.extern.slf4j.Slf4j;
import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 会话过期 / Will Delay 分桶调度队列
 * <p>
 * 按秒分桶，单线程周期扫描；每 tick 限批，避免大规模同时过期造成长停顿。
 *
 * @author maxid
 * @since 2026/12/2
 */
@Slf4j
public final class ExpiryQueue implements Disposable {

    /**
     * 任务类型
     */
    public enum TaskType {
        /**
         * 会话过期
         */
        SESSION_EXPIRY,
        /**
         * Will 延迟发布
         */
        WILL
    }

    private final long                                       tickMillis;
    private final int                                        maxTasksPerTick;
    private final boolean                                    ownsScheduler;
    private final Scheduler                                  scheduler;
    private final ConcurrentHashMap<Long, ConcurrentHashMap<String, ExpiryTask>> buckets =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ExpiryTask>                          tasks   =
            new ConcurrentHashMap<>();
    private final Disposable                                 ticker;
    private volatile boolean                                 disposed;

    /**
     * 创建并启动过期队列
     *
     * @param tickMillis     扫描周期
     * @param maxTasksPerTick 单 tick 最大任务数
     */
    public ExpiryQueue(long tickMillis, int maxTasksPerTick) {
        this(tickMillis, maxTasksPerTick, null, true);
    }

    /**
     * 创建过期队列（测试可关闭自动启动）
     *
     * @param tickMillis      扫描周期
     * @param maxTasksPerTick 单 tick 最大任务数
     * @param scheduler       调度器；null 时创建专用单线程
     * @param autoStart       是否启动周期扫描
     */
    ExpiryQueue(long tickMillis, int maxTasksPerTick, Scheduler scheduler, boolean autoStart) {
        this.tickMillis = Math.max(1L, tickMillis);
        this.maxTasksPerTick = Math.max(1, maxTasksPerTick);
        this.ownsScheduler = scheduler == null;
        this.scheduler = scheduler != null ? scheduler : Schedulers.newSingle("jmqx-session-expiry");
        this.ticker = autoStart ? this.scheduler.schedulePeriodically(
                () -> {
                    try {
                        sweepOnce(System.currentTimeMillis());
                    } catch (Exception e) {
                        log.error("session expiry sweep error", e);
                    }
                },
                this.tickMillis, this.tickMillis, TimeUnit.MILLISECONDS) : null;
    }

    /**
     * 调度任务；同 key + type 的旧任务会被取消
     *
     * @param key      会话标识
     * @param type     任务类型
     * @param deadline 截止时间（epoch millis）
     * @param action   任务动作
     */
    public void schedule(String key, TaskType type, long deadline, Runnable action) {
        String taskKey = taskKey(key, type);
        long bucketKey = bucketOf(deadline);
        ExpiryTask task = new ExpiryTask(taskKey, bucketKey, action, new AtomicBoolean(false));
        ExpiryTask old = tasks.put(taskKey, task);
        if (old != null) {
            old.cancelled.set(true);
            removeFromBucket(old);
        }
        buckets.compute(bucketKey, (k, bucket) -> {
            ConcurrentHashMap<String, ExpiryTask> target = bucket;
            if (target == null) {
                target = new ConcurrentHashMap<>();
            }
            target.put(taskKey, task);
            return target;
        });
    }

    /**
     * 取消任务
     *
     * @param key  会话标识
     * @param type 任务类型
     */
    public void cancel(String key, TaskType type) {
        ExpiryTask task = tasks.remove(taskKey(key, type));
        if (task != null) {
            task.cancelled.set(true);
            removeFromBucket(task);
        }
    }

    /**
     * 执行一次扫描（测试可见）
     *
     * @param now 当前时间（epoch millis）
     */
    void sweepOnce(long now) {
        long currentBucket = bucketOf(now);
        int processed = 0;
        for (Long bucketKey : buckets.keySet()) {
            if (bucketKey > currentBucket) {
                continue;
            }
            ConcurrentHashMap<String, ExpiryTask> bucket = buckets.get(bucketKey);
            if (bucket == null) {
                continue;
            }
            Iterator<Map.Entry<String, ExpiryTask>> iterator = bucket.entrySet().iterator();
            while (iterator.hasNext() && processed < maxTasksPerTick) {
                Map.Entry<String, ExpiryTask> entry = iterator.next();
                iterator.remove();
                processed++;
                ExpiryTask task = entry.getValue();
                tasks.remove(entry.getKey(), task);
                if (task.cancelled.get()) {
                    continue;
                }
                try {
                    task.action.run();
                } catch (Exception e) {
                    log.warn("session expiry task error key={}", entry.getKey(), e);
                }
            }
            buckets.computeIfPresent(bucketKey, (k, b) -> b.isEmpty() ? null : b);
            if (processed >= maxTasksPerTick) {
                break;
            }
        }
    }

    /**
     * 关闭队列
     */
    @Override
    public void dispose() {
        if (disposed) {
            return;
        }
        disposed = true;
        if (ticker != null && !ticker.isDisposed()) {
            ticker.dispose();
        }
        if (ownsScheduler) {
            scheduler.dispose();
        }
        buckets.clear();
        tasks.clear();
    }

    /**
     * 是否已关闭
     *
     * @return 是否已关闭
     */
    @Override
    public boolean isDisposed() {
        return disposed || (ticker != null && ticker.isDisposed());
    }

    private void removeFromBucket(ExpiryTask task) {
        ConcurrentHashMap<String, ExpiryTask> bucket = buckets.get(task.bucketKey());
        if (bucket == null) {
            return;
        }
        bucket.remove(task.key(), task);
        buckets.computeIfPresent(task.bucketKey(), (k, b) -> b.isEmpty() ? null : b);
    }

    private String taskKey(String key, TaskType type) {
        return type.name() + ':' + key;
    }

    private long bucketOf(long deadline) {
        return deadline / tickMillis * tickMillis;
    }

    /**
     * 过期任务
     */
    private record ExpiryTask(String key, long bucketKey, Runnable action, AtomicBoolean cancelled) {
    }
}
