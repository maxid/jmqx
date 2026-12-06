package plus.jmqx.broker.mqtt.registry.impl;

import io.netty.handler.codec.mqtt.MqttQoS;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.topic.TreeNode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 默认共享订阅注册表。
 *
 * <p>匹配复用 {@link TreeNode}，保证与普通订阅一致的 {@code +}/{@code #} 语义；
 * 组内成员使用写时复制列表，选路使用每组独立的原子游标。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public class DefaultSharedSubscriptionRegistry implements SharedSubscriptionRegistry {

    private static final int MATCH_CACHE_LIMIT = 2048;

    private final ConcurrentHashMap<SharedKey, Group> groups = new ConcurrentHashMap<>();

    private final ConcurrentHashMap<MqttSession, Set<SharedKey>> sessionGroups = new ConcurrentHashMap<>();

    private final TreeNode root = new TreeNode("root");

    /**
     * 串行化全部写操作（注册、注销、会话清理），避免 groups/sessionGroups 的 check-then-act 丢失并发更新
     */
    private final ReentrantLock writeLock = new ReentrantLock();

    /**
     * 匹配缓存版本；每次写操作递增，用于丢弃并发读写窗口内产生的旧缓存
     */
    private final AtomicLong cacheVersion = new AtomicLong();

    private final Map<String, CachedMatch> matchCache =
            Collections.synchronizedMap(new LinkedHashMap<String, CachedMatch>(64, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, CachedMatch> eldest) {
                    return size() > MATCH_CACHE_LIMIT;
                }
            });

    /**
     * 注册成员。
     *
     * @param key     共享组键
     * @param session 成员会话
     */
    @Override
    public void register(SharedKey key, MqttSession session) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(session, "session");
        writeLock.lock();
        try {
            if (session.getStatus() == SessionStatus.DESTROYED) {
                return;
            }
            groups.compute(key, (ignored, group) -> {
                Group target = group == null ? new Group() : group;
                target.members.addIfAbsent(session);
                return target;
            });
            sessionGroups.compute(session, (ignored, keys) -> {
                Set<SharedKey> target = keys == null ? ConcurrentHashMap.newKeySet() : keys;
                target.add(key);
                return target;
            });

            Subscription subscription = session.getSubscription(fullFilter(key));
            MqttQoS qos = subscription == null ? MqttQoS.AT_MOST_ONCE : subscription.getGrantedQos();
            root.addSubscribeTopic(new SharedSubscribeTopic(
                    key.baseFilter(), qos, session, key.shareName()));
            invalidateMatchCache();
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 移除成员。
     *
     * @param key     共享组键
     * @param session 成员会话
     */
    @Override
    public void unregister(SharedKey key, MqttSession session) {
        if (key == null || session == null) {
            return;
        }
        writeLock.lock();
        try {
            groups.computeIfPresent(key, (ignored, group) -> {
                group.members.remove(session);
                return group.members.isEmpty() ? null : group;
            });
            sessionGroups.computeIfPresent(session, (ignored, keys) -> {
                keys.remove(key);
                return keys.isEmpty() ? null : keys;
            });
            root.removeSubscribeTopic(new SharedSubscribeTopic(
                    key.baseFilter(), MqttQoS.AT_MOST_ONCE, session, key.shareName()));
            invalidateMatchCache();
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 移除会话的全部共享成员关系。
     *
     * <p>应在会话销毁流程中、且该会话不再接受新订阅之后调用；写锁保证与并发
     * {@link #register(SharedKey, MqttSession)} 串行化，避免清理过程中重新建立成员关系。</p>
     *
     * @param session 会话
     */
    @Override
    public void removeSession(MqttSession session) {
        if (session == null) {
            return;
        }
        writeLock.lock();
        try {
            Set<SharedKey> keys = sessionGroups.remove(session);
            if (keys == null || keys.isEmpty()) {
                return;
            }
            for (SharedKey key : List.copyOf(keys)) {
                unregister(key, session);
            }
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 返回匹配主题的共享组。
     *
     * @param topicName 实际主题
     * @return 共享组键列表
     */
    @Override
    public List<SharedKey> match(String topicName) {
        if (topicName == null || topicName.isEmpty() || groups.isEmpty()) {
            return List.of();
        }
        CachedMatch cached = matchCache.get(topicName);
        long version = cacheVersion.get();
        if (cached != null && cached.version() == version) {
            return cached.keys();
        }
        List<SubscribeTopic> matched = root.getSubscribeByTopic(topicName);
        List<SharedKey> result;
        if (matched.isEmpty()) {
            result = List.of();
        } else {
            Set<SharedKey> keys = new LinkedHashSet<>();
            for (SubscribeTopic topic : matched) {
                if (topic instanceof SharedSubscribeTopic shared) {
                    keys.add(new SharedKey(shared.getShareName(), shared.getTopicFilter()));
                }
            }
            result = List.copyOf(keys);
        }
        matchCache.put(topicName, new CachedMatch(version, result));
        return result;
    }

    /**
     * 组内轮询一个在线成员。
     *
     * @param key 共享组键
     * @return 选中成员；无可用成员返回 {@code null}
     */
    @Override
    public Selection select(SharedKey key) {
        if (key == null) {
            return null;
        }
        Group group = groups.get(key);
        if (group == null) {
            return null;
        }
        MqttSession[] members = group.members.toArray(new MqttSession[0]);
        int size = members.length;
        if (size == 0) {
            return null;
        }
        int start = Math.floorMod(group.cursor.getAndIncrement(), size);
        String fullFilter = fullFilter(key);
        for (int i = 0; i < size; i++) {
            MqttSession session = members[(start + i) % size];
            if (session.getStatus() != SessionStatus.ONLINE) {
                continue;
            }
            Subscription subscription = session.getSubscription(fullFilter);
            if (subscription != null) {
                return new Selection(session, subscription);
            }
        }
        return null;
    }

    /**
     * 组内是否还有成员（含离线）。
     *
     * @param key 共享组键
     * @return 是否有成员
     */
    @Override
    public boolean hasMembers(SharedKey key) {
        if (key == null) {
            return false;
        }
        Group group = groups.get(key);
        return group != null && !group.members.isEmpty();
    }

    /**
     * 组内是否有在线成员。
     *
     * @param key 共享组键
     * @return 是否有在线成员
     */
    @Override
    public boolean hasOnlineMember(SharedKey key) {
        if (key == null) {
            return false;
        }
        Group group = groups.get(key);
        if (group == null) {
            return false;
        }
        String fullFilter = fullFilter(key);
        for (MqttSession session : group.members) {
            if (session.getStatus() == SessionStatus.ONLINE
                    && session.getSubscription(fullFilter) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * 共享组总数。
     *
     * @return 组数
     */
    @Override
    public int count() {
        return groups.size();
    }

    private static String fullFilter(SharedKey key) {
        return "$share/" + key.shareName() + "/" + key.baseFilter();
    }

    private void invalidateMatchCache() {
        cacheVersion.incrementAndGet();
        matchCache.clear();
    }

    /**
     * 带版本的匹配缓存条目。
     *
     * @param version 生成该结果时的缓存版本
     * @param keys    匹配到的共享组
     */
    private record CachedMatch(long version, List<SharedKey> keys) {
    }

    private static final class Group {
        private final CopyOnWriteArrayList<MqttSession> members = new CopyOnWriteArrayList<>();
        private final AtomicInteger cursor = new AtomicInteger();
    }

    private static final class SharedSubscribeTopic extends SubscribeTopic {
        private final String shareName;

        private SharedSubscribeTopic(String baseFilter, MqttQoS qos,
                                     MqttSession session, String shareName) {
            super(baseFilter, qos, session);
            this.shareName = shareName;
        }

        private String getShareName() {
            return shareName;
        }

        @Override
        public boolean equals(Object o) {
            if (!super.equals(o)) {
                return false;
            }
            return shareName.equals(((SharedSubscribeTopic) o).shareName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), shareName);
        }
    }
}
