package plus.jmqx.broker.mqtt.message;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.cluster.impl.DefaultClusterRegistry;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SharedSubscriptionDispatcherTest {

    @Test
    void roundRobinsLocalMembersAndSkipsOffline() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession first = session("c1", "$share/g/t", null);
        CapturingSession second = session("c2", "$share/g/t", null);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "t");
        registry.register(key, first);
        registry.register(key, second);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, null);

        MqttPublishMessage message = publish("t", false);
        try {
            assertEquals(1, dispatcher.dispatch(message, first, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false));
            assertEquals(1, dispatcher.dispatch(message, first, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false));

            assertEquals(1, first.written.size());
            assertEquals(1, second.written.size());

            first.setStatus(SessionStatus.OFFLINE);
            assertEquals(1, dispatcher.dispatch(message, first, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false));
            assertEquals(1, first.written.size());
            assertEquals(2, second.written.size());
        } finally {
            release(message, first, second);
        }
    }

    @Test
    void carriesSubscriptionIdentifierAndRetainAsPublished() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession session = session("c1", "$share/g/t", 9);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "t");
        registry.register(key, session);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, null);

        MqttPublishMessage message = publish("t", true);
        try {
            dispatcher.dispatch(message, session, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false);

            MqttPublishMessage outbound = (MqttPublishMessage) session.written.get(0);
            assertTrue(outbound.fixedHeader().isRetain());
            assertEquals(1, outbound.variableHeader().properties()
                    .getProperties(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()).size());
        } finally {
            release(message, session);
        }
    }

    @Test
    void expiredMessageIsNotDeliveredToSharedMember() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession session = session("c1", "$share/g/t", null);
        registry.register(new SharedSubscriptionRegistry.SharedKey("g", "t"), session);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, null);
        MqttPublishMessage message = publish("t", false);
        message.variableHeader().properties().add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 0));
        long receivedAt = System.currentTimeMillis();
        PublishProperties properties = PublishProperties.fromPublish(message, receivedAt);
        try {
            assertEquals(0, dispatcher.dispatch(message, session, properties,
                    properties.expiryAtMillis(), false));
            assertTrue(session.written.isEmpty());
        } finally {
            release(message, session);
        }
    }

    @Test
    void clusteredFlagSuppressesSharedFanOut() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession session = session("c1", "$share/g/t", null);
        registry.register(new SharedSubscriptionRegistry.SharedKey("g", "t"), session);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, null);
        MqttPublishMessage message = publish("t", false);
        try {
            assertEquals(0, dispatcher.dispatch(message, session,
                    PublishProperties.fromPublish(message, System.currentTimeMillis()), null, true));
            assertTrue(session.written.isEmpty());
        } finally {
            release(message, session);
        }
    }

    @Test
    void choosesRemoteNodeAndSendsPublishShared() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                "g", "t/+", Set.of("ns:node-2")));
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, cluster, config);

        MqttPublishMessage message = publish("t/1", false);
        try {
            assertEquals(1, dispatcher.dispatch(message, null,
                    PublishProperties.fromPublish(message, System.currentTimeMillis()), null, false));

            assertEquals(1, cluster.spread.size());
            ClusterMessage clusterMessage = cluster.spread.get(0);
            assertEquals(ClusterMessage.ClusterEvent.PUBLISH_SHARED, clusterMessage.getClusterEvent());
            assertEquals("ns:node-2", clusterMessage.getTargetNode());
            HeapMqttMessage heap = (HeapMqttMessage) clusterMessage.getMessage();
            assertEquals("g", heap.getShareName());
            assertEquals("t/+", heap.getShareFilter());
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void localAndRemoteCandidatesAlternate() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                "g", "t/+", Set.of("ns:node-2")));
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession local = session("c1", "$share/g/t/+", null);
        registry.register(new SharedSubscriptionRegistry.SharedKey("g", "t/+"), local);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, cluster, config);

        MqttPublishMessage message = publish("t/1", false);
        MqttPublishMessage unrelated = publish("u/x", false);
        try {
            assertEquals(1, dispatcher.dispatch(message, local, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false));

            // 无关主题走快路径，不得重置共享组游标
            cluster.routes = List.of();
            assertEquals(0, dispatcher.dispatch(unrelated, local, PublishProperties.fromPublish(
                    unrelated, System.currentTimeMillis()), null, false));
            cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                    "g", "t/+", Set.of("ns:node-2")));

            assertEquals(1, dispatcher.dispatch(message, local, PublishProperties.fromPublish(
                    message, System.currentTimeMillis()), null, false));

            assertEquals(1, local.written.size());
            assertEquals(1, cluster.spread.size());
        } finally {
            MessageUtils.safeRelease(unrelated);
            release(message, local);
        }
    }

    @Test
    void countMatchesIncludesLocalAndRemoteGroups() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                "h", "t/+", Set.of("ns:node-2")));
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession local = session("c1", "$share/g/t/+", null);
        registry.register(new SharedSubscriptionRegistry.SharedKey("g", "t/+"), local);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, cluster, config);

        assertEquals(2, dispatcher.countMatches("t/1"));
        local.setStatus(SessionStatus.OFFLINE);
        assertEquals(1, dispatcher.countMatches("t/1"));
    }

    @Test
    void allOfflineGroupDropsWithoutDelivery() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        CapturingSession session = session("c1", "$share/g/t", null);
        registry.register(new SharedSubscriptionRegistry.SharedKey("g", "t"), session);
        session.setStatus(SessionStatus.OFFLINE);
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, null);

        MqttPublishMessage message = publish("t", false);
        try {
            assertEquals(0, dispatcher.dispatch(message, session,
                    PublishProperties.fromPublish(message, System.currentTimeMillis()), null, false));
            assertTrue(session.written.isEmpty());
        } finally {
            release(message, session);
        }
    }

    @Test
    void excludesLocalNodeFromRemoteCandidates() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                "g", "t/+", Set.of(config.getClusterConfig().getClusterId())));
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, cluster, config);

        MqttPublishMessage message = publish("t/1", false);
        try {
            assertEquals(0, dispatcher.dispatch(message, null,
                    PublishProperties.fromPublish(message, System.currentTimeMillis()), null, false));
            assertTrue(cluster.spread.isEmpty());
            assertEquals(0, dispatcher.countMatches("t/1"));
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    @Test
    void stripsPublisherSubscriptionIdentifiersBeforeRemoteSend() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        cluster.routes = List.of(new ClusterRegistry.SharedRoute(
                "g", "t/+", Set.of("ns:node-2")));
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionDispatcher dispatcher = dispatcher(registry, cluster, config);

        MqttPublishMessage message = publish("t/1", true);
        PublishProperties properties = PublishProperties.fromPublish(
                message, System.currentTimeMillis()).withSubscriptionIdentifiers(List.of(42));
        try {
            assertEquals(1, dispatcher.dispatch(message, null, properties, null, false));

            HeapMqttMessage heap = (HeapMqttMessage) cluster.spread.get(0).getMessage();
            assertTrue(heap.getProperties().getSubscriptionIdentifiers().isEmpty());
            assertEquals(MqttQoS.AT_LEAST_ONCE.value(), heap.getQos());
            assertTrue(heap.isRetain());
        } finally {
            MessageUtils.safeRelease(message);
        }
    }

    private static SharedSubscriptionDispatcher dispatcher(
            SharedSubscriptionRegistry registry, ClusterRegistry cluster) {
        return dispatcher(registry, cluster, new MqttConfiguration());
    }

    private static SharedSubscriptionDispatcher dispatcher(
            SharedSubscriptionRegistry registry, ClusterRegistry cluster, MqttConfiguration config) {
        return new SharedSubscriptionDispatcher(config, cluster, registry);
    }

    private static MqttConfiguration clusterConfig() {
        String namespace = "shared-dispatcher-" + UUID.randomUUID();
        String node = "node-1";
        MqttConfiguration config = new MqttConfiguration();
        config.getClusterConfig().setEnabled(true);
        config.getClusterConfig().setNamespace(namespace);
        config.getClusterConfig().setNode(node);
        NamespaceContextHolder.get(namespace, node).setClusterScheduler(Schedulers.immediate());
        return config;
    }

    private static CapturingSession session(String clientId, String fullFilter, Integer sid) {
        CapturingSession session = new CapturingSession();
        session.setClientId(clientId);
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        session.putSubscription(new Subscription(fullFilter, MqttQoS.AT_LEAST_ONCE,
                false, true, MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, sid));
        return session;
    }

    private static MqttPublishMessage publish(String topic, boolean retain) {
        return MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE, retain, 1,
                topic, Unpooled.wrappedBuffer(new byte[]{1, 2, 3}), new MqttProperties());
    }

    private static void release(MqttPublishMessage source, CapturingSession... sessions) {
        MessageUtils.safeRelease(source);
        for (CapturingSession session : sessions) {
            for (MqttMessage message : session.written) {
                MessageUtils.safeRelease(message);
            }
        }
    }

    private static final class CapturingSession extends MqttSession {
        private final List<MqttMessage> written = new ArrayList<>();

        private CapturingSession() {
            setAtomicInteger(new AtomicInteger());
            setQos2MsgCache(new ConcurrentHashMap<>());
            setReplyMqttMessageMap(new ConcurrentHashMap<>());
        }

        @Override
        public boolean write(MqttMessage mqttMessage, boolean retry) {
            written.add(mqttMessage);
            return true;
        }
    }

    private static final class RecordingCluster extends DefaultClusterRegistry {
        private final List<ClusterMessage> spread = new ArrayList<>();
        private List<ClusterRegistry.SharedRoute> routes = List.of();

        @Override
        public Mono<Void> spreadMessage(ClusterMessage clusterMessage) {
            spread.add(clusterMessage);
            return Mono.empty();
        }

        @Override
        public List<ClusterRegistry.SharedRoute> resolveSharedRoutes(String topic) {
            return routes;
        }
    }
}
