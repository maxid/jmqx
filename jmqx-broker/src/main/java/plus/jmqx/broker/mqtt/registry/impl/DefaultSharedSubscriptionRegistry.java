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

    private final Map<String, List<SharedKey>> matchCache =
            Collections.synchronizedMap(new LinkedHashMap<String, List<SharedKey>>(64, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, List<SharedKey>> eldest) {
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
        Group group = groups.computeIfAbsent(key, ignored -> new Group());
        group.members.addIfAbsent(session);
        sessionGroups.computeIfAbsent(session, ignored -> ConcurrentHashMap.newKeySet()).add(key);

        Subscription subscription = session.getSubscription(fullFilter(key));
        MqttQoS qos = subscription == null ? MqttQoS.AT_MOST_ONCE : subscription.getGrantedQos();
        root.addSubscribeTopic(new SharedSubscribeTopic(
                key.baseFilter(), qos, session, key.shareName()));
        invalidateMatchCache();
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
        Group group = groups.get(key);
        if (group != null) {
            group.members.remove(session);
            if (group.members.isEmpty()) {
                groups.remove(key, group);
            }
        }
        Set<SharedKey> keys = sessionGroups.get(session);
        if (keys != null) {
            keys.remove(key);
            if (keys.isEmpty()) {
                sessionGroups.remove(session, keys);
            }
        }
        root.removeSubscribeTopic(new SharedSubscribeTopic(
                key.baseFilter(), MqttQoS.AT_MOST_ONCE, session, key.shareName()));
        invalidateMatchCache();
    }

    /**
     * 移除会话的全部共享成员关系。
     *
     * @param session 会话
     */
    @Override
    public void removeSession(MqttSession session) {
        Set<SharedKey> keys = sessionGroups.remove(session);
        if (keys == null || keys.isEmpty()) {
            return;
        }
        for (SharedKey key : List.copyOf(keys)) {
            unregister(key, session);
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
        List<SharedKey> cached = matchCache.get(topicName);
        if (cached != null) {
            return cached;
        }
        List<SubscribeTopic> matched = root.getSubscribeByTopic(topicName);
        if (matched.isEmpty()) {
            List<SharedKey> empty = List.of();
            matchCache.put(topicName, empty);
            return empty;
        }
        Set<SharedKey> keys = new LinkedHashSet<>();
        for (SubscribeTopic topic : matched) {
            SharedSubscribeTopic shared = (SharedSubscribeTopic) topic;
            keys.add(new SharedKey(shared.getShareName(), shared.getTopicFilter()));
        }
        List<SharedKey> result = List.copyOf(keys);
        matchCache.put(topicName, result);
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
        matchCache.clear();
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
