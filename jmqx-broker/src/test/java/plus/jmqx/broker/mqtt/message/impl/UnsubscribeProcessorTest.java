package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttUnsubscribeMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthExecutor;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthRegistry;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.cluster.impl.DefaultClusterRegistry;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ContextHolder;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.SubscribeTopicMessage;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.topic.Subscription;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.context.Context;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UnsubscribeProcessorTest {

    @Test
    void buildsSuccessAndNoSubscriptionExistedCodes() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.putSubscription(new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
                        .SEND_AT_SUBSCRIBE, null));

        DefaultTopicRegistry registry = new DefaultTopicRegistry();
        registry.registrySubscribeTopic("a/b", session, MqttQoS.AT_LEAST_ONCE);

        List<Integer> codes = UnsubscribeProcessor.removeSubscriptions(session, registry,
                List.of("a/b", "missing/topic"));

        assertEquals(List.of(0x00, 0x11), codes);
        assertNull(session.getSubscription("a/b"));
        assertEquals(0, session.subscriptionCount());
        assertTrue(registry.getSubscribesByTopic("a/b", MqttQoS.AT_LEAST_ONCE).isEmpty());
    }

    @Test
    void removesSharedMemberAndSkipsClusterUntilLastMember() {
        MqttSession first = MqttConnection.init(null, null).currentSession();
        first.setClientId("s1");
        first.setStatus(SessionStatus.ONLINE);
        MqttSession second = MqttConnection.init(null, null).currentSession();
        second.setClientId("s2");
        second.setStatus(SessionStatus.ONLINE);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "a/b");
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        first.putSubscription(new Subscription("$share/g/a/b", MqttQoS.AT_LEAST_ONCE,
                false, false,
                io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
                        .SEND_AT_SUBSCRIBE, null));
        second.putSubscription(new Subscription("$share/g/a/b", MqttQoS.AT_LEAST_ONCE,
                false, false,
                io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
                        .SEND_AT_SUBSCRIBE, null));
        shared.register(key, first);
        shared.register(key, second);

        assertFalse(UnsubscribeProcessor.shouldUnsubscribeCluster("$share/g/a/b", shared));
        List<Integer> codes = UnsubscribeProcessor.removeSubscriptions(first,
                new DefaultTopicRegistry(), shared, List.of("$share/g/a/b"));
        assertEquals(List.of(0x00), codes);
        assertTrue(shared.hasMembers(key));
        assertFalse(UnsubscribeProcessor.shouldUnsubscribeCluster("$share/g/a/b", shared));

        UnsubscribeProcessor.removeSubscriptions(second,
                new DefaultTopicRegistry(), shared, List.of("$share/g/a/b"));
        assertFalse(shared.hasMembers(key));
        assertTrue(UnsubscribeProcessor.shouldUnsubscribeCluster("$share/g/a/b", shared));
    }

    @Test
    void sharedUnsubscribeRejectedWithoutSharedRegistry() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        assertThrows(IllegalArgumentException.class, () ->
                UnsubscribeProcessor.removeSubscriptions(session, new DefaultTopicRegistry(),
                        List.of("$share/g/a/b")));
    }

    @Test
    void processSkipsClusterUntilLastSharedMember() {
        ProcessContext context = new ProcessContext();
        MqttSession first = onlineSession("s1", "$share/g/a/b");
        MqttSession second = onlineSession("s2", "$share/g/a/b");
        context.sharedRegistry().register(sharedKey("g", "a/b"), first);
        context.sharedRegistry().register(sharedKey("g", "a/b"), second);

        process(context, first, List.of("$share/g/a/b"));
        assertTrue(unsubscribes(context.clusterRegistry(), "$share/g/a/b").isEmpty());

        process(context, second, List.of("$share/g/a/b"));
        List<SubscribeTopicMessage> messages =
                unsubscribes(context.clusterRegistry(), "$share/g/a/b");
        assertEquals(1, messages.size());
        assertFalse(messages.get(0).isSubscribe());
    }

    @Test
    void processUnsubscribesClusterForPlainFilter() {
        ProcessContext context = new ProcessContext();
        MqttSession session = onlineSession("plain", "a/b");

        process(context, session, List.of("a/b"));

        assertEquals(1, unsubscribes(context.clusterRegistry(), "a/b").size());
    }

    @Test
    void processDoesNotUnsubscribeClusterForInvalidSharedFilter() {
        ProcessContext context = new ProcessContext();
        MqttSession session = onlineSession("invalid");

        process(context, session, List.of("$share/g/"));

        assertTrue(unsubscribes(context.clusterRegistry(), "$share/g/").isEmpty());
    }

    @Test
    void processOnlyUnsubscribesClusterForEmptiedSharedGroup() {
        ProcessContext context = new ProcessContext();
        MqttSession first = onlineSession("f", "$share/g/a/b", "$share/h/a/b");
        MqttSession second = onlineSession("s", "$share/g/a/b");
        context.sharedRegistry().register(sharedKey("g", "a/b"), first);
        context.sharedRegistry().register(sharedKey("g", "a/b"), second);
        context.sharedRegistry().register(sharedKey("h", "a/b"), first);

        process(context, first, List.of("$share/g/a/b", "$share/h/a/b"));

        assertTrue(unsubscribes(context.clusterRegistry(), "$share/g/a/b").isEmpty());
        assertEquals(1, unsubscribes(context.clusterRegistry(), "$share/h/a/b").size());
    }

    private static MqttSession onlineSession(String clientId, String... filters) {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId(clientId);
        session.setStatus(SessionStatus.ONLINE);
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        for (String filter : filters) {
            session.putSubscription(new Subscription(filter, MqttQoS.AT_LEAST_ONCE,
                    false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        }
        return session;
    }

    private static SharedSubscriptionRegistry.SharedKey sharedKey(String shareName,
                                                                  String baseFilter) {
        return new SharedSubscriptionRegistry.SharedKey(shareName, baseFilter);
    }

    private static void process(ProcessContext context, MqttSession session,
                                List<String> filters) {
        MqttUnsubscribeMessage message = MqttMessageBuilder.unSubMessage(1, filters);
        MessageWrapper<MqttUnsubscribeMessage> wrapper =
                new MessageWrapper<>(message, System.currentTimeMillis(), Boolean.FALSE);
        context.processor().process(wrapper, session,
                Context.of(ReceiveContext.class, context));
    }

    private static List<SubscribeTopicMessage> unsubscribes(RecordingCluster cluster,
                                                            String filter) {
        return cluster.spread.stream()
                .filter(m -> m.getClusterEvent() == ClusterMessage.ClusterEvent.SUBSCRIBE)
                .map(ClusterMessage::getMessage)
                .filter(SubscribeTopicMessage.class::isInstance)
                .map(SubscribeTopicMessage.class::cast)
                .filter(m -> !m.isSubscribe() && filter.equals(m.getTopicFilter()))
                .toList();
    }

    /**
     * 记录集群扩散消息的假注册中心。
     */
    private static final class RecordingCluster extends DefaultClusterRegistry {

        private final List<ClusterMessage> spread = new ArrayList<>();

        @Override
        public Mono<Void> spreadMessage(ClusterMessage clusterMessage) {
            spread.add(clusterMessage);
            return Mono.empty();
        }
    }

    /**
     * 流程测试用最小接收上下文：真实主题/共享注册表、记录型集群注册中心，
     * 集群调度器使用 immediate 以便同步断言扩散副作用。
     */
    private static final class ProcessContext implements ReceiveContext<MqttConfiguration> {

        private final MqttConfiguration          config;
        private final RecordingCluster           clusterRegistry = new RecordingCluster();
        private final TopicRegistry              topicRegistry   = new DefaultTopicRegistry();
        private final SharedSubscriptionRegistry sharedRegistry =
                new DefaultSharedSubscriptionRegistry();
        private final String                     namespace;
        private final String                     node;

        private ProcessContext() {
            this.namespace = "test-ns-" + UUID.randomUUID();
            this.node = "test-node-" + UUID.randomUUID();
            this.config = new MqttConfiguration();
            config.getClusterConfig().setEnabled(true);
            config.getClusterConfig().setNamespace(namespace);
            config.getClusterConfig().setNode(node);
            ContextHolder holder = NamespaceContextHolder.get(namespace, node);
            holder.setClusterScheduler(Schedulers.immediate());
        }

        private UnsubscribeProcessor processor() {
            UnsubscribeProcessor processor = new UnsubscribeProcessor();
            processor.setNamespace(namespace);
            processor.setNode(node);
            return processor;
        }

        private RecordingCluster clusterRegistry() {
            return clusterRegistry;
        }

        private SharedSubscriptionRegistry sharedRegistry() {
            return sharedRegistry;
        }

        @Override
        public MqttConfiguration getConfiguration() {
            return config;
        }

        @Override
        public plus.jmqx.broker.mqtt.retry.TimeAckManager getTimeAckManager() {
            return null;
        }

        @Override
        public ClusterRegistry getClusterRegistry() {
            return clusterRegistry;
        }

        @Override
        public plus.jmqx.broker.mqtt.registry.EventRegistry getEventRegistry() {
            return null;
        }

        @Override
        public plus.jmqx.broker.mqtt.registry.SessionRegistry getSessionRegistry() {
            return null;
        }

        @Override
        public TopicRegistry getTopicRegistry() {
            return topicRegistry;
        }

        @Override
        public SharedSubscriptionRegistry getSharedSubscriptionRegistry() {
            return sharedRegistry;
        }

        @Override
        public plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher
        getSharedSubscriptionDispatcher() {
            return null;
        }

        @Override
        public plus.jmqx.broker.mqtt.registry.MessageRegistry getMessageRegistry() {
            return null;
        }

        @Override
        public plus.jmqx.broker.mqtt.message.MessageDispatcher getMessageDispatcher() {
            return null;
        }

        @Override
        public plus.jmqx.broker.acl.AclManager getAclManager() {
            return null;
        }

        @Override
        public plus.jmqx.broker.acl.AclExecutor getAclExecutor() {
            return null;
        }

        @Override
        public plus.jmqx.broker.auth.AuthManager getAuthManager() {
            return null;
        }

        @Override
        public plus.jmqx.broker.auth.AuthExecutor getAuthExecutor() {
            return null;
        }

        @Override
        public EnhancedAuthRegistry getEnhancedAuthRegistry() {
            return null;
        }

        @Override
        public EnhancedAuthExecutor getEnhancedAuthExecutor() {
            return null;
        }

        @Override
        public void dispatch(Consumer<plus.jmqx.broker.mqtt.message.dispatch.PlatformDispatcher>
                                     consumer) {
        }

        @Override
        public void accept(MqttSession session, MessageWrapper<MqttMessage> wrapper) {
        }
    }
}
