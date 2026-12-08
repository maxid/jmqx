package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttPublishMessage;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry.Selection;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry.SharedKey;
import plus.jmqx.broker.mqtt.util.JacksonUtil;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import plus.jmqx.broker.concurrent.SchedulerTasks;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 共享订阅选路与投递。
 *
 * <p>按 {@code (shareName, baseFilter)} 组选路：候选为本节点（存在在线成员时）与远程节点，
 * 使用每组独立的节点游标轮询；本地候选由注册表再轮询一个在线成员，远程候选发送定向
 * {@code PUBLISH_SHARED}。集群投递为 best-effort，失败只记录指标。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
@Slf4j
public final class SharedSubscriptionDispatcher {

    private static final Candidate LOCAL = new Candidate(true, null);

    /**
     * 节点游标表基准上限；仅在超过两倍时整体清空（滞回，避免频繁重置轮询位置）。
     */
    private static final int NODE_CURSOR_LIMIT = 4096;

    private final MqttConfiguration config;
    private final ClusterRegistry clusterRegistry;
    private final SharedSubscriptionRegistry sharedRegistry;
    private final ConcurrentHashMap<SharedKey, AtomicInteger> nodeCursors = new ConcurrentHashMap<>();

    /**
     * 构造分发器。
     *
     * @param config          MQTT 配置，可空（非 MQTT 上下文/测试）
     * @param clusterRegistry 集群注册中心，可空
     * @param sharedRegistry  共享订阅注册表
     */
    public SharedSubscriptionDispatcher(MqttConfiguration config,
                                        ClusterRegistry clusterRegistry,
                                        SharedSubscriptionRegistry sharedRegistry) {
        this.config = config;
        this.clusterRegistry = clusterRegistry;
        this.sharedRegistry = Objects.requireNonNull(sharedRegistry, "sharedRegistry");
    }

    /**
     * 对发布主题执行共享选路与投递。
     *
     * @param message        发布消息
     * @param publisher      发布者会话，可空
     * @param properties     可持久化发布属性
     * @param expiryAtMillis 绝对过期时间，可空
     * @param clustered      是否为集群收到的普通 PUBLISH
     * @return 至少有一个候选的组数
     */
    public int dispatch(MqttPublishMessage message, MqttSession publisher,
                        PublishProperties properties, Long expiryAtMillis, boolean clustered) {
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(properties, "properties");
        if (clustered) {
            return 0;
        }
        if (expiryAtMillis != null && expiryAtMillis <= System.currentTimeMillis()) {
            MetricsManagerHolder.get().recordDroppedMessage("message_expired");
            return 0;
        }
        String topic = message.variableHeader().topicName();
        List<SharedKey> localKeys = sharedRegistry.match(topic);
        Map<SharedKey, Set<String>> remote = remoteRoutes(topic);
        if (localKeys.isEmpty() && remote.isEmpty()) {
            return 0;
        }
        Set<SharedKey> keys = new LinkedHashSet<>(localKeys.size() + remote.size());
        keys.addAll(localKeys);
        keys.addAll(remote.keySet());
        int dispatched = 0;
        for (SharedKey key : keys) {
            List<Candidate> candidates = candidates(key, remote.get(key));
            if (candidates.isEmpty()) {
                // 组内成员全部离线且无远程节点：等价于“无在线本地成员”，记录丢弃指标
                MetricsManagerHolder.get().recordDroppedMessage("shared_no_member");
                nodeCursors.remove(key);
                continue;
            }
            int index = Math.floorMod(nodeCursor(key).getAndIncrement(), candidates.size());
            Candidate candidate = candidates.get(index);
            if (candidate.local()) {
                deliverLocal(key, message, properties, expiryAtMillis);
            } else {
                sendShared(key, candidate.nodeId(), message, publisher, properties);
            }
            dispatched++;
            if (!sharedRegistry.hasMembers(key) && !remote.containsKey(key)) {
                nodeCursors.remove(key);
            }
        }
        return dispatched;
    }

    /**
     * 统计匹配且至少有一个候选的组数（不选路、不发送）。
     *
     * @param topicName 发布主题
     * @return 组数
     */
    public int countMatches(String topicName) {
        List<SharedKey> localKeys = sharedRegistry.match(topicName);
        Map<SharedKey, Set<String>> remote = remoteRoutes(topicName);
        if (localKeys.isEmpty() && remote.isEmpty()) {
            return 0;
        }
        Set<SharedKey> keys = new LinkedHashSet<>(localKeys.size() + remote.size());
        keys.addAll(localKeys);
        keys.addAll(remote.keySet());
        int count = 0;
        for (SharedKey key : keys) {
            if (sharedRegistry.hasOnlineMember(key)
                    || !remote.getOrDefault(key, Set.of()).isEmpty()) {
                count++;
            }
        }
        return count;
    }

    /**
     * 在本地共享组成员中轮询一个在线成员并投递。
     *
     * @param key            共享组键
     * @param message        发布消息
     * @param properties     可持久化发布属性
     * @param expiryAtMillis 绝对过期时间，可空
     */
    public void deliverLocal(SharedKey key, MqttPublishMessage message,
                             PublishProperties properties, Long expiryAtMillis) {
        if (expiryAtMillis != null && expiryAtMillis <= System.currentTimeMillis()) {
            MetricsManagerHolder.get().recordDroppedMessage("message_expired");
            return;
        }
        Selection selection = sharedRegistry.select(key);
        if (selection == null) {
            MetricsManagerHolder.get().recordDroppedMessage("shared_no_member");
            return;
        }
        SubscriptionDelivery.Delivery delivery = SubscriptionDelivery.planForSubscription(
                selection.session(), selection.subscription(),
                message.fixedHeader().qosLevel(), message.fixedHeader().isRetain());
        if (delivery == null) {
            if (selection.session().getStatus() != SessionStatus.ONLINE) {
                MetricsManagerHolder.get().recordDroppedMessage("shared_no_member");
            }
            return;
        }
        long now = System.currentTimeMillis();
        MqttPublishMessage outbound = MessageUtils.wrapPublishMessage(message, delivery.qos(),
                delivery.packetId(), selection.session().getProtocolVersion(), delivery.retain(),
                delivery.extraProperties(), expiryAtMillis, now);
        selection.session().write(outbound, delivery.qos().value() > 0);
    }

    private List<Candidate> candidates(SharedKey key, Set<String> remoteNodes) {
        List<Candidate> candidates = new ArrayList<>();
        if (sharedRegistry.hasOnlineMember(key)) {
            candidates.add(LOCAL);
        }
        if (remoteNodes != null && !remoteNodes.isEmpty()) {
            for (String node : new TreeSet<>(remoteNodes)) {
                candidates.add(new Candidate(false, node));
            }
        }
        return candidates;
    }

    private Map<SharedKey, Set<String>> remoteRoutes(String topic) {
        if (clusterRegistry == null || config == null) {
            return Map.of();
        }
        MqttConfiguration.ClusterConfig clusterConfig = config.getClusterConfig();
        if (clusterConfig == null || !clusterConfig.isEnabled()) {
            return Map.of();
        }
        List<ClusterRegistry.SharedRoute> routes = clusterRegistry.resolveSharedRoutes(topic);
        if (routes == null || routes.isEmpty()) {
            return Map.of();
        }
        Map<SharedKey, Set<String>> remote = new LinkedHashMap<>();
        String localNodeId = clusterConfig.getClusterId();
        for (ClusterRegistry.SharedRoute route : routes) {
            Set<String> nodes = new TreeSet<>(route.nodeIds());
            if (localNodeId != null) {
                nodes.remove(localNodeId);
            }
            if (!nodes.isEmpty()) {
                remote.put(new SharedKey(route.shareName(), route.filter()), nodes);
            }
        }
        return remote;
    }

    private AtomicInteger nodeCursor(SharedKey key) {
        if (nodeCursors.size() > NODE_CURSOR_LIMIT * 2) {
            nodeCursors.clear();
        }
        return nodeCursors.computeIfAbsent(key, ignored -> new AtomicInteger());
    }

    private void sendShared(SharedKey key, String targetNode, MqttPublishMessage message,
                            MqttSession publisher, PublishProperties properties) {
        if (config == null || clusterRegistry == null) {
            return;
        }
        MqttConfiguration.ClusterConfig clusterConfig = config.getClusterConfig();
        if (clusterConfig == null || !clusterConfig.isEnabled()) {
            return;
        }
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(System.currentTimeMillis())
                .clientId(publisher == null ? null : publisher.getClientId())
                .message(JacksonUtil.dynamic(new String(
                        MessageUtils.copyReleaseByteBuf(message.payload()),
                        StandardCharsets.UTF_8)))
                .topic(message.variableHeader().topicName())
                .retain(message.fixedHeader().isRetain())
                .qos(message.fixedHeader().qosLevel().value())
                .properties(properties.withSubscriptionIdentifiers(List.of()))
                .shareName(key.shareName())
                .shareFilter(key.baseFilter())
                .build();
        ClusterMessage clusterMessage = new ClusterMessage(
                heap, ClusterMessage.ClusterEvent.PUBLISH_SHARED);
        clusterMessage.setTargetNode(targetNode);
        SchedulerTasks.subscribeOnCluster(
                NamespaceContextHolder.get(clusterConfig.getNamespace(), clusterConfig.getNode()),
                clusterRegistry.spreadPublishMessage(clusterMessage))
                .subscribe(ignored -> { }, err -> log.debug("shared cluster send failed", err));
    }

    private record Candidate(boolean local, String nodeId) {
    }
}
