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
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 会话过期 / Will Delay 分桶调度队列
 * <p>
 * 按 tickMillis 分桶，单线程周期扫描；每 tick 预算同时约束扫描与执行，避免大规模
 * 未到期或同时到期条目造成长停顿，超预算的条目留到后续 tick 继续处理。
 * <p>
 * 并发契约：{@code tasks} 是权威索引，{@code buckets} 是辅助索引；锁顺序固定为
 * lifecycle read -> tasks bin -> bucket monitor -> ConcurrentSkipListMap internal。
 * bucket monitor 保护桶的插入、删除以及“判空后从外层映射摘除”三个动作。dispose 先发布
 * disposed，再持 lifecycle write 等待在途 schedule 退出，随后替换并清理索引，保证退役
 * 过程不会与插入竞争；sweep/cancel 只删除不插入，不参与 lifecycle 锁。
 * <p>
 * 终止语义：{@link #dispose()} 之后不再接受 schedule/cancel；与 dispose 并发的 schedule
 * 会在 compute 返回后以 value 匹配方式清理自己的任务与桶条目，作为防御性兜底。sweep
 * 在每个条目处理前检查 disposed，关闭后立即返回。ticker 包装层捕获 {@link Throwable}
 * 并记录日志，保证单次 Error（例如 Will 回调中的 StackOverflowError）不会永久终止周期
 * 扫描；单任务 action 的异常仍按 {@link Exception} 隔离，Error 会中止当前 tick，但后续
 * tick 继续执行。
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
    private volatile ConcurrentSkipListMap<Long, ConcurrentHashMap<String, ExpiryTask>> buckets =
            new ConcurrentSkipListMap<>();
    private volatile ConcurrentHashMap<String, ExpiryTask> tasks = new ConcurrentHashMap<>();
    private final Disposable                                 ticker;
    /**
     * 生命周期读写锁：schedule 持读锁完成“检查 disposed + 插入 + 事后清理”，dispose 持写锁
     * 等待在途 schedule 结束后再替换并清理索引（旧映射整体退役）。sweep/cancel 只删除不插入，
     * 无需参与该锁。
     */
    private final ReentrantReadWriteLock                     lifecycleLock = new ReentrantReadWriteLock();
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
                    } catch (Throwable t) {
                        // 单次 Error 不得永久终止周期扫描；下一 tick 继续
                        log.error("session expiry sweep error", t);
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
        lifecycleLock.readLock().lock();
        try {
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
            if (disposed) {
                // dispose 先发布 disposed 再等待写锁，本方法持读锁期间可能观察到该标记；
                // dispose 的索引替换会等待本方法退出。这里无条件做两步 value 校验清理，
                // 作为防御性兜底，且不会误删并发 schedule 的新任务。
                task.cancelled.set(true);
                tasks.remove(taskKey, task);
                removeFromBucket(task);
            }
        } finally {
            lifecycleLock.readLock().unlock();
        }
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
     * <p>
     * 每 tick 预算 {@code maxTasksPerTick} 同时约束扫描与执行：无论条目是否到期，每检查
     * 一个桶条目都计入扫描预算；扫描或执行任一预算用尽即停止本 tick，超预算的条目留到
     * 后续 tick 继续处理。取舍：同一当前桶内，未到期条目可能使后面的已到期条目延迟到
     * 下一 tick 处理，延迟上界为 tick 粒度，不丢任务。
     * <p>
     * 每个条目处理前检查 disposed，关闭后立即返回；claim 成功后、执行 action 前还会再检查
     * 一次（best-effort）。单个任务 action 抛出的
     * {@link Exception} 仅记录并继续本 tick；{@link Error} 会中止本 tick，但 ticker 包装层
     * 捕获后后续 tick 仍会继续。
     *
     * @param now 当前时间（epoch millis）
     * @return 本次扫描实际检查过的桶条目数量
     */
    int sweepOnce(long now) {
        if (disposed) {
            return 0;
        }
        long currentBucket = bucketOf(now);
        int scanned = 0;
        int processed = 0;
        boolean budgetExhausted = false;
        for (Map.Entry<Long, ConcurrentHashMap<String, ExpiryTask>> bucketEntry
                : buckets.headMap(currentBucket, true).entrySet()) {
            Long bucketKey = bucketEntry.getKey();
            ConcurrentHashMap<String, ExpiryTask> bucket = bucketEntry.getValue();
            for (Map.Entry<String, ExpiryTask> entry : bucket.entrySet()) {
                if (disposed) {
                    return scanned;
                }
                scanned++;
                ExpiryTask task = entry.getValue();
                if (task.deadline() <= now) {
                    processed++;
                    boolean claimed = tasks.remove(entry.getKey(), task);
                    if (claimed) {
                        removeFromBucket(bucketKey, entry.getKey(), task);
                    }
                    if (!claimed || task.cancelled.get()) {
                        // claim 失败说明该任务已被替换、取消，或已被并发清扫者摘除。
                        // 此时不删桶条目是保守做法：替换/取消线程会以 value 匹配方式删除
                        // 自己的条目，最坏情况下该条目会在后续 tick 被再次扫描并清理。
                        // 注意：JDK 17 的 ConcurrentHashMap.remove(k, v) 在 compute 执行期间
                        // 会阻塞等待映射发布，因此不存在“映射尚未发布导致 claim 失败”的窗口；
                        // 保留桶条目仅为防御性设计。
                    } else {
                        if (disposed) {
                            return scanned;
                        }
                        try {
                            task.action.run();
                        } catch (Exception e) {
                            log.warn("session expiry task error key={}", entry.getKey(), e);
                        }
                    }
                }
                if (processed >= maxTasksPerTick) {
                    budgetExhausted = true;
                    break;
                }
                if (scanned >= maxTasksPerTick) {
                    budgetExhausted = true;
                    break;
                }
            }
            removeBucketIfEmpty(bucketKey, bucket);
            if (budgetExhausted) {
                break;
            }
        }
        return scanned;
    }

    /**
     * 关闭队列
     * <p>
     * 先发布 disposed 标记，再获取写锁排斥所有在途 schedule；随后在写锁内把 tasks /
     * buckets 替换为新的空映射，并清理退役的旧映射。ConcurrentHashMap.clear() 与并发
     * 插入不是原子的：插入可能落在 clear 已扫过该 bin 之后。因此这里用写锁排斥在途
     * schedule，并通过整体替换映射退役旧索引，旧映射的清理即使不完整也不影响关闭后的
     * 活状态。先清 tasks 再清 buckets，缩小并发 sweep 观察到“有桶无任务”的窗口。
     */
    @Override
    public void dispose() {
        if (disposed) {
            return;
        }
        disposed = true;
        lifecycleLock.writeLock().lock();
        try {
            if (ticker != null && !ticker.isDisposed()) {
                ticker.dispose();
            }
            if (ownsScheduler) {
                scheduler.dispose();
            }
            ConcurrentHashMap<String, ExpiryTask> retiredTasks = tasks;
            ConcurrentSkipListMap<Long, ConcurrentHashMap<String, ExpiryTask>> retiredBuckets = buckets;
            tasks = new ConcurrentHashMap<>();
            buckets = new ConcurrentSkipListMap<>();
            retiredTasks.clear();
            retiredBuckets.clear();
        } finally {
            lifecycleLock.writeLock().unlock();
        }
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
