package plus.jmqx.broker.mqtt.session;

import lombok.extern.slf4j.Slf4j;
import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 会话过期 / Will Delay 分桶调度队列
 * <p>
 * 按 tickMillis 分桶，单线程周期扫描；每 tick 限批，避免大规模同时过期造成长停顿。
 * <p>
 * 并发契约：{@code tasks} 是权威索引，{@code buckets} 是辅助索引；锁顺序固定为
 * tasks bin -> bucket monitor -> ConcurrentSkipListMap internal。bucket monitor 保护
 * 桶的插入、删除以及“判空后从外层映射摘除”三个动作。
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
    private final ConcurrentSkipListMap<Long, ConcurrentHashMap<String, ExpiryTask>> buckets =
            new ConcurrentSkipListMap<>();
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
        this.scheduler = scheduler != null ? scheduler : Schedulers.newSingle("jmqx-session-expiry", true);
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
        Objects.requireNonNull(action, "action");
        if (disposed) {
            return;
        }
        String taskKey = taskKey(key, type);
        long bucketKey = bucketOf(deadline);
        ExpiryTask task = new ExpiryTask(taskKey, bucketKey, deadline, action, new AtomicBoolean(false));
        tasks.compute(taskKey, (k, old) -> {
            if (old != null) {
                old.cancelled.set(true);
                removeFromBucket(old);
            }
            insertIntoBucket(bucketKey, taskKey, task);
            return task;
        });
    }

    /**
     * 取消任务
     *
     * @param key  会话标识
     * @param type 任务类型
     */
    public void cancel(String key, TaskType type) {
        if (disposed) {
            return;
        }
        tasks.computeIfPresent(taskKey(key, type), (k, task) -> {
            task.cancelled.set(true);
            removeFromBucket(task);
            return null;
        });
    }

    /**
     * 执行一次扫描（测试可见）
     *
     * @param now 当前时间（epoch millis）
     */
    void sweepOnce(long now) {
        if (disposed) {
            return;
        }
        long currentBucket = bucketOf(now);
        int processed = 0;
        for (Map.Entry<Long, ConcurrentHashMap<String, ExpiryTask>> bucketEntry
                : buckets.headMap(currentBucket, true).entrySet()) {
            Long bucketKey = bucketEntry.getKey();
            ConcurrentHashMap<String, ExpiryTask> bucket = bucketEntry.getValue();
            for (Map.Entry<String, ExpiryTask> entry : bucket.entrySet()) {
                if (processed >= maxTasksPerTick) {
                    break;
                }
                ExpiryTask task = entry.getValue();
                if (task.deadline() > now) {
                    continue;
                }
                processed++;
                boolean claimed = tasks.remove(entry.getKey(), task);
                if (claimed) {
                    removeFromBucket(bucketKey, entry.getKey(), task);
                }
                if (!claimed || task.cancelled.get()) {
                    continue;
                }
                try {
                    task.action.run();
                } catch (Exception e) {
                    log.warn("session expiry task error key={}", entry.getKey(), e);
                }
            }
            removeBucketIfEmpty(bucketKey, bucket);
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

    int taskCount() {
        return tasks.size();
    }

    int bucketCount() {
        return buckets.size();
    }

    private void insertIntoBucket(long bucketKey, String taskKey, ExpiryTask task) {
        for (;;) {
            ConcurrentHashMap<String, ExpiryTask> bucket = buckets.get(bucketKey);
            if (bucket == null) {
                ConcurrentHashMap<String, ExpiryTask> fresh = new ConcurrentHashMap<>();
                fresh.put(taskKey, task);
                if (buckets.putIfAbsent(bucketKey, fresh) == null) {
                    return;
                }
                continue;
            }
            synchronized (bucket) {
                bucket.put(taskKey, task);
                if (buckets.get(bucketKey) == bucket) {
                    return;
                }
            }
        }
    }

    private void removeFromBucket(ExpiryTask task) {
        removeFromBucket(task.bucketKey(), task.taskKey(), task);
    }

    private void removeFromBucket(long bucketKey, String taskKey, ExpiryTask task) {
        ConcurrentHashMap<String, ExpiryTask> bucket = buckets.get(bucketKey);
        if (bucket == null) {
            return;
        }
        synchronized (bucket) {
            bucket.remove(taskKey, task);
            removeBucketIfEmptyLocked(bucketKey, bucket);
        }
    }

    private void removeBucketIfEmpty(long bucketKey, ConcurrentHashMap<String, ExpiryTask> bucket) {
        synchronized (bucket) {
            removeBucketIfEmptyLocked(bucketKey, bucket);
        }
    }

    private void removeBucketIfEmptyLocked(long bucketKey, ConcurrentHashMap<String, ExpiryTask> bucket) {
        if (bucket.isEmpty()) {
            buckets.remove(bucketKey, bucket);
        }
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
    private record ExpiryTask(String taskKey, long bucketKey, long deadline, Runnable action,
                              AtomicBoolean cancelled) {
    }
}
