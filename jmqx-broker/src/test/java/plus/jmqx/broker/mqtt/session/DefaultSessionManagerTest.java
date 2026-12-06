package plus.jmqx.broker.mqtt.session;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.impl.DefaultClusterRegistry;
import plus.jmqx.broker.config.ConnectMode;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttDisconnectInfo;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.message.SubscribeTopicMessage;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.REASON_STRING;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.USER_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultSessionManagerTest {

    private DefaultSessionManager manager(MqttConfiguration config) {
        return new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        });
    }

    private MqttConfiguration clusterConfig() {
        MqttConfiguration config = config();
        config.getClusterConfig().setEnabled(true);
        config.getClusterConfig().setNamespace("test-ns-cluster");
        config.getClusterConfig().setNode("test-node-cluster");
        return config;
    }

    private DefaultSessionManager clusterManager(MqttConfiguration config, RecordingCluster cluster,
                                                 DefaultSharedSubscriptionRegistry shared) {
        NamespaceContextHolder.get(config.getClusterConfig().getNamespace(),
                config.getClusterConfig().getNode()).setClusterScheduler(Schedulers.immediate());
        return new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), cluster, session -> {
        }, shared, new SharedSubscriptionDispatcher(config, cluster, shared));
    }

    private static List<SubscribeTopicMessage> unsubscribes(RecordingCluster cluster, String filter) {
        return cluster.spread.stream()
                .filter(m -> m.getClusterEvent() == ClusterMessage.ClusterEvent.SUBSCRIBE)
                .map(ClusterMessage::getMessage)
                .filter(SubscribeTopicMessage.class::isInstance)
                .map(SubscribeTopicMessage.class::cast)
                .filter(m -> !m.isSubscribe() && filter.equals(m.getTopicFilter()))
                .toList();
    }

    private MqttConfiguration config() {
        MqttConfiguration config = new MqttConfiguration();
        config.setSessionExpirySweepIntervalMillis(10L);
        config.setConnectMode(ConnectMode.KICK);
        config.setNotKickSeconds(0);
        return config;
    }

    private ConnectRequest request(String clientId, boolean cleanStart, long expiry) {
        return request(clientId, MqttVersion.MQTT_5, cleanStart, expiry);
    }

    private ConnectRequest request(String clientId, MqttVersion version, boolean cleanStart, long expiry) {
        return new ConnectRequest(clientId, null, null, version.protocolLevel(),
                60, cleanStart, expiry, null);
    }

    @Test
    void newSessionThenResumeKeepsSubscription() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection first = MqttConnection.init(null, null);

            ConnectResult created = manager.connect(first, request("c1", false, 30));
            assertFalse(created.sessionPresent());
            MqttSession session = created.session();
            session.setStatus(SessionStatus.ONLINE);
            session.putSubscription(new plus.jmqx.broker.mqtt.topic.Subscription(
                    "t/1", io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, false, false,
                    io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
            manager.detach(first);

            MqttConnection second = MqttConnection.init(null, null);
            ConnectResult resumed = manager.connect(second, request("c1", false, 30));
            assertTrue(resumed.sessionPresent());
            assertSame(session, resumed.session());
            assertEquals(1, resumed.session().subscriptionCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void cleanStartDestroysOldSession() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c2", false, 30)).session();
            old.setStatus(SessionStatus.ONLINE);

            MqttConnection second = MqttConnection.init(null, null);
            ConnectResult result = manager.connect(second, request("c2", true, 30));
            assertFalse(result.sessionPresent());
            assertFalse(old == result.session());
            assertEquals(SessionStatus.ONLINE, result.session().getStatus());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void normalDisconnectSchedulesExpiryAndClearsWill() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c3", false, 30)).session();
            session.setWill(MqttSession.Will.builder().willTopic("w").willMessage(new byte[]{1}).build());
            session.setStatus(SessionStatus.ONLINE);

            manager.disconnect(session, (byte) 0x00, null);
            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            assertEquals(null, session.getWill());
            assertEquals(0, session.getWillAt());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void disconnectWithWillReasonKeepsDelayedWill() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-will-reason", false, 30)).session();
            MqttSession.Will will = MqttSession.Will.builder()
                    .willTopic("w/reason")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE)
                    .delaySeconds(5)
                    .build();
            session.setWill(will);
            session.setStatus(SessionStatus.ONLINE);

            manager.disconnect(session, (byte) 0x04, null);

            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            assertSame(will, session.getWill());
            assertTrue(session.getExpireAt() > System.currentTimeMillis());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void disconnectExpiryOverrideUpdatesPersistentSession() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-expiry-override", false, 30)).session();
            session.setStatus(SessionStatus.ONLINE);

            manager.disconnect(session, (byte) 0x00, 60L);

            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            assertEquals(60L, session.getSessionExpiryInterval());
            assertTrue(session.isSessionPersistent());
            assertTrue(session.getExpireAt() > System.currentTimeMillis());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void recordedCleanDisconnectSuppressesWillOnNetworkClose() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-intent-clean", false, 30)).session();
            session.setWill(MqttSession.Will.builder()
                    .willTopic("w/intent").willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE).delaySeconds(5).build());

            connection.recordDisconnect(new MqttDisconnectInfo((byte) 0x00, null));
            manager.detach(connection);

            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            assertNull(session.getWill());
            assertEquals(0, session.getWillAt());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void recordedWillDisconnectKeepsDelayedWillOnNetworkClose() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-intent-will", false, 30)).session();
            MqttSession.Will will = MqttSession.Will.builder()
                    .willTopic("w/intent-will").willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE).delaySeconds(5).build();
            session.setWill(will);

            connection.recordDisconnect(new MqttDisconnectInfo((byte) 0x04, null));
            manager.detach(connection);

            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            assertSame(will, session.getWill());
            assertTrue(session.getWillAt() > System.currentTimeMillis());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void recordedDisconnectAppliesExpiryOverrideOnNetworkClose() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-intent-expiry", false, 30)).session();

            connection.recordDisconnect(new MqttDisconnectInfo((byte) 0x00, 60L));
            manager.detach(connection);

            assertEquals(60L, session.getSessionExpiryInterval());
            assertTrue(session.isSessionPersistent());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void disconnectOnOfflineSessionDoesNotMutateWill() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-offline-will", false, 30)).session();
            MqttSession.Will will = MqttSession.Will.builder()
                    .willTopic("w/offline")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE)
                    .delaySeconds(5)
                    .build();
            session.setWill(will);
            manager.detach(connection);
            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            long expiry = session.getSessionExpiryInterval();

            manager.disconnect(session, (byte) 0x00, null);

            assertSame(will, session.getWill());
            assertEquals(expiry, session.getSessionExpiryInterval());
            assertEquals(SessionStatus.OFFLINE, session.getStatus());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void takeoverReleasesOldConnection() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession session = manager.connect(first, request("c-takeover", false, 30)).session();
            assertSame(session, first.currentSession());

            MqttConnection second = MqttConnection.init(null, null);
            ConnectResult resumed = manager.connect(second, request("c-takeover", false, 30));

            assertTrue(resumed.sessionPresent());
            assertSame(session, resumed.session());
            assertNull(first.currentSession());
            assertFalse(first.isCurrent(session));
            assertSame(session, second.currentSession());
            assertSame(second, session.getMqttConnection());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void takeoverSendsV5DisconnectWithDiagnostics() {
        MqttConfiguration config = config();
        config.setReasonStringEnabled(true);
        config.setServerUserProperties(Map.of("server", "jmqx"));
        DefaultSessionManager manager = manager(config);
        try {
            CapturingConnection first = new CapturingConnection();
            MqttSession session = manager.connect(first, request("c-takeover-diag", false, 30)).session();
            session.setStatus(SessionStatus.ONLINE);

            MqttConnection second = MqttConnection.init(null, null);
            manager.connect(second, request("c-takeover-diag", false, 30));

            assertNotNull(first.outbound);
            assertEquals(MqttMessageType.DISCONNECT, first.outbound.fixedHeader().messageType());
            MqttReasonCodeAndPropertiesVariableHeader header =
                    (MqttReasonCodeAndPropertiesVariableHeader) first.outbound.variableHeader();
            assertEquals(0x8E, header.reasonCode() & 0xFF);
            assertNotNull(header.properties().getProperty(REASON_STRING.value()));
            assertEquals("jmqx", ((MqttProperties.UserProperty) header.properties()
                    .getProperties(USER_PROPERTY.value()).get(0)).value().value);
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void detachClearsConnectionCountedFlag() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-counted", false, 30)).session();
            session.setConnectionCounted(true);

            manager.detach(connection);

            assertFalse(session.isConnectionCounted());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void takeoverClearsConnectionCountedFlag() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession session = manager.connect(first, request("c-counted-takeover", false, 30)).session();
            session.setConnectionCounted(true);

            MqttConnection second = MqttConnection.init(null, null);
            manager.connect(second, request("c-counted-takeover", false, 30));

            assertFalse(session.isConnectionCounted());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void destroyClearsConnectionCountedFlag() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-counted-destroy", false, 30)).session();
            session.setConnectionCounted(true);

            manager.destroy(session, SessionManager.DestroyReason.CLUSTER_CLOSE);

            assertFalse(session.isConnectionCounted());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void uniqueModeRejectsOnlineDuplicate() {
        MqttConfiguration config = config();
        config.setConnectMode(ConnectMode.UNIQUE);
        DefaultSessionManager manager = manager(config);
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession session = manager.connect(first, request("c-unique", false, 30)).session();
            MqttConnection second = MqttConnection.init(null, null);

            SessionManager.ConnectRejectedException rejected = assertThrows(
                    SessionManager.ConnectRejectedException.class,
                    () -> manager.connect(second, request("c-unique", false, 30)));
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID.byteValue(),
                    rejected.reasonCode());
            assertSame(session, manager.get("c-unique"));
            assertEquals(SessionStatus.INIT, second.currentSession().getStatus());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void uniqueModeRejectsCleanStartDuplicate() {
        MqttConfiguration config = config();
        config.setConnectMode(ConnectMode.UNIQUE);
        DefaultSessionManager manager = manager(config);
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession session = manager.connect(first, request("c-unique-clean", false, 30)).session();
            session.putSubscription(new plus.jmqx.broker.mqtt.topic.Subscription(
                    "t/keep", io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, false, false,
                    io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
            MqttConnection second = MqttConnection.init(null, null);

            assertThrows(SessionManager.ConnectRejectedException.class,
                    () -> manager.connect(second, request("c-unique-clean", true, 30)));
            assertEquals(SessionStatus.ONLINE, session.getStatus());
            assertSame(session, manager.get("c-unique-clean"));
            assertEquals(1, session.subscriptionCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void kickProtectionRejectsRecentDuplicate() {
        MqttConfiguration config = config();
        config.setConnectMode(ConnectMode.KICK);
        config.setNotKickSeconds(30);
        DefaultSessionManager manager = manager(config);
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession session = manager.connect(first, request("c-protect", false, 30)).session();
            session.setConnectTime(System.currentTimeMillis());
            MqttConnection second = MqttConnection.init(null, null);

            SessionManager.ConnectRejectedException rejected = assertThrows(
                    SessionManager.ConnectRejectedException.class,
                    () -> manager.connect(second, request("c-protect", false, 30)));
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID.byteValue(),
                    rejected.reasonCode());
            assertSame(first, session.getMqttConnection());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void secondConnectOnSameConnectionRejected() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-once", false, 30)).session();

            assertThrows(IllegalStateException.class,
                    () -> manager.connect(connection, request("c-once", false, 30)));

            assertSame(session, connection.currentSession());
            assertEquals(SessionStatus.ONLINE, session.getStatus());
            assertEquals(1, manager.sessionCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void connectReservationIsSingleUse() {
        MqttConnection connection = MqttConnection.init(null, null);

        assertTrue(connection.tryReserveConnect());
        assertFalse(connection.tryReserveConnect());
    }

    @Test
    void destroyAdvancesGeneration() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c-destroy-gen", false, 30)).session();
            long generation = old.getGeneration();

            MqttConnection second = MqttConnection.init(null, null);
            MqttSession fresh = manager.connect(second, request("c-destroy-gen", true, 30)).session();

            assertTrue(old.getGeneration() > generation);
            assertEquals(SessionStatus.DESTROYED, old.getStatus());
            assertEquals(SessionStatus.ONLINE, fresh.getStatus());
            assertFalse(old == fresh);
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void zeroExpectedGenerationSkipsDisconnectFence() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-zero-gen", false, 30)).session();

            manager.disconnect(session, (byte) 0x00, null, 0L);

            assertEquals(SessionStatus.OFFLINE, session.getStatus());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void staleDisconnectGenerationIsIgnored() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession session = manager.connect(first, request("c-gen", false, 30)).session();
            long staleGeneration = session.getGeneration();

            MqttConnection second = MqttConnection.init(null, null);
            manager.connect(second, request("c-gen", false, 30));
            assertTrue(session.getGeneration() != staleGeneration);

            manager.disconnect(session, (byte) 0x00, null, staleGeneration);
            assertEquals(SessionStatus.ONLINE, session.getStatus());
            assertSame(second, session.getMqttConnection());

            manager.disconnect(session, (byte) 0x00, null, session.getGeneration());
            assertEquals(SessionStatus.OFFLINE, session.getStatus());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void zeroExpiryDestroysOnDetach() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-zero", false, 0)).session();

            manager.detach(connection);

            assertEquals(SessionStatus.DESTROYED, session.getStatus());
            assertNull(manager.get("c-zero"));
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void maxExpiryKeepsSession() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection,
                    request("c-max", false, Long.MAX_VALUE)).session();

            manager.detach(connection);

            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            assertSame(session, manager.get("c-max"));
            assertEquals(Long.MAX_VALUE, session.getExpireAt());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void throwingEventSinkDoesNotBreakDetach() {
        MqttConfiguration config = config();
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
            throw new RuntimeException("sink failure");
        });
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-sink", false, 30)).session();

            assertDoesNotThrow(() -> manager.detach(connection));

            assertEquals(SessionStatus.OFFLINE, session.getStatus());
            assertSame(session, manager.get("c-sink"));
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void staleDestroyDoesNotTouchNewSession() {
        DefaultSessionRegistry registry = new DefaultSessionRegistry();
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), registry,
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c9", false, 30)).session();
            assertSame(old, registry.get("c9"));

            MqttSession fresh = new MqttSession();
            fresh.setClientId("c9");
            fresh.setStatus(SessionStatus.ONLINE);
            registry.registry("c9", fresh);

            messages.saveSessionMessage(SessionMessage.builder()
                    .clientId("c9").topic("t").qos(0).body(new byte[]{1}).build());

            manager.destroy(old, SessionManager.DestroyReason.EXPIRED);

            assertSame(fresh, registry.get("c9"));
            assertEquals(1, messages.getSessionMessage("c9").size());
            assertEquals(SessionStatus.DESTROYED, old.getStatus());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void requeueStoresTailForCurrentSession() {
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-requeue", false, 30)).session();
            manager.detach(connection);

            SessionMessage message = SessionMessage.builder()
                    .clientId("c-requeue").topic("t").qos(1).body(new byte[]{1}).build();
            manager.requeue(session, List.of(message));

            assertEquals(1, messages.getSessionMessage("c-requeue").size());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void requeueDropsTailAfterCleanStartReplacement() {
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionRegistry registry = new DefaultSessionRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), registry,
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c-requeue-clean", false, 30)).session();

            MqttConnection second = MqttConnection.init(null, null);
            manager.connect(second, request("c-requeue-clean", true, 30));

            manager.requeue(old, List.of(SessionMessage.builder()
                    .clientId("c-requeue-clean").topic("t").qos(1).body(new byte[]{1}).build()));

            assertTrue(messages.getSessionMessage("c-requeue-clean").isEmpty());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void detachMovesPendingMessagesToOfflineQueue() {
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("queue-detach", false, 30)).session();
            session.configureOutbound(1, 10);
            MqttPublishMessage message = plus.jmqx.broker.mqtt.message.MqttMessageBuilder.publishMessage(
                    false, MqttQoS.AT_LEAST_ONCE, 1, "q/t",
                    Unpooled.wrappedBuffer(new byte[]{1}));
            session.sendPublish(message);

            manager.detach(connection);

            assertEquals(1, messages.getSessionMessage("queue-detach").size());
            assertEquals(0, session.pendingCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void takeoverKeepsPendingMessages() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession session = manager.connect(first, request("queue-takeover", false, 30)).session();
            session.configureOutbound(1, 10);
            // 用会返回 SUBMITTED 的假连接写入首条消息，形成真实在途配额
            SubmittingConnection owner = new SubmittingConnection();
            owner.attach(session);
            session.sendPublish(MqttMessageBuilder.publishMessage(
                    false, MqttQoS.AT_LEAST_ONCE, 1, "q/t",
                    Unpooled.wrappedBuffer(new byte[]{1})));
            // 配额已满，第二条消息进入待发队列
            session.sendPublish(MqttMessageBuilder.publishMessage(
                    false, MqttQoS.AT_LEAST_ONCE, 2, "q/t",
                    Unpooled.wrappedBuffer(new byte[]{2})));

            assertEquals(1, session.inflightCount());
            assertEquals(1, session.pendingCount());

            MqttConnection second = MqttConnection.init(null, null);
            manager.connect(second, request("queue-takeover", false, 30));

            assertEquals(1, session.pendingCount());
            assertEquals(0, session.inflightCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void destroyClearsOutboundQueue() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("queue-destroy", false, 30)).session();
            session.configureOutbound(1, 10);
            session.sendPublish(MqttMessageBuilder.publishMessage(
                    false, MqttQoS.AT_LEAST_ONCE, 1, "q/t",
                    Unpooled.wrappedBuffer(new byte[]{1})));
            assertEquals(1, session.pendingCount());

            manager.destroy(session, SessionManager.DestroyReason.CLUSTER_CLOSE);

            assertEquals(0, session.pendingCount());
            assertEquals(0, session.inflightCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void nonPersistentDetachDiscardsPendingMessages() {
        CountingMessageRegistry messages = new CountingMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("queue-detach-np", false, 0)).session();
            session.configureOutbound(1, 10);
            session.sendPublish(MqttMessageBuilder.publishMessage(
                    false, MqttQoS.AT_LEAST_ONCE, 1, "q/t",
                    Unpooled.wrappedBuffer(new byte[]{1})));
            assertEquals(1, session.pendingCount());

            manager.detach(connection);

            assertEquals(0, messages.saves);
            assertTrue(messages.getSessionMessage("queue-detach-np").isEmpty());
            assertEquals(0, session.pendingCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void capExpiryProtocolAware() {
        MqttConfiguration config = config();
        config.setMaxSessionExpiryInterval(10L);
        DefaultSessionManager manager = manager(config);
        try {
            MqttConnection v3Connection = MqttConnection.init(null, null);
            ConnectResult v3 = manager.connect(v3Connection,
                    request("c-cap-v3", MqttVersion.MQTT_3_1_1, false, 100));
            assertEquals(100L, v3.sessionExpiryInterval());
            assertEquals(100L, v3.session().getSessionExpiryInterval());

            MqttConnection v5Connection = MqttConnection.init(null, null);
            ConnectResult v5 = manager.connect(v5Connection,
                    request("c-cap-v5", MqttVersion.MQTT_5, false, 100));
            assertEquals(10L, v5.sessionExpiryInterval());
            assertEquals(10L, v5.session().getSessionExpiryInterval());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void willWithoutQosDoesNotThrow() {
        DefaultSessionManager manager = manager(config());
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-will", false, 0)).session();
            session.setWill(MqttSession.Will.builder().willTopic("w").willMessage(new byte[]{1}).build());

            assertDoesNotThrow(() -> manager.detach(connection));

            assertEquals(SessionStatus.DESTROYED, session.getStatus());
            assertNull(manager.get("c-will"));
            assertNull(session.getWill());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void reconnectAfterExpiryStartsNewSession() {
        MqttConfiguration config = config();
        config.setSessionExpirySweepIntervalMillis(60_000L);
        DefaultSessionManager manager = manager(config);
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c-expired", false, 1)).session();
            old.setStatus(SessionStatus.ONLINE);
            manager.detach(first);
            old.setExpireAt(System.currentTimeMillis() - 1);

            MqttConnection second = MqttConnection.init(null, null);
            ConnectResult result = manager.connect(second, request("c-expired", false, 30));

            assertFalse(result.sessionPresent());
            assertNotSame(old, result.session());
            assertEquals(SessionStatus.DESTROYED, old.getStatus());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void reconnectAfterExpiredSessionPublishesDueWill() {
        MqttConfiguration config = config();
        config.setSessionExpirySweepIntervalMillis(60_000L);
        DefaultTopicRegistry topics = new DefaultTopicRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                topics, new DefaultMessageRegistry(), null, session -> {
        });
        List<MqttMessage> captured = new ArrayList<>();
        MqttSession subscriber = new MqttSession() {
            @Override
            public boolean write(MqttMessage message, boolean retry) {
                captured.add(message);
                return true;
            }
        };
        subscriber.setClientId("sub-exp-will");
        subscriber.setStatus(SessionStatus.ONLINE);
        subscriber.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        topics.registrySubscribeTopic("w/expired", subscriber, MqttQoS.AT_MOST_ONCE);
        subscriber.putSubscription(new Subscription("w/expired", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c-exp-will", false, 1)).session();
            old.setWill(MqttSession.Will.builder()
                    .willTopic("w/expired")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE)
                    .delaySeconds(5)
                    .build());
            old.setStatus(SessionStatus.ONLINE);
            manager.detach(first);
            old.setExpireAt(System.currentTimeMillis() - 1);

            MqttConnection second = MqttConnection.init(null, null);
            ConnectResult result = manager.connect(second, request("c-exp-will", false, 30));

            assertFalse(result.sessionPresent());
            assertEquals(SessionStatus.DESTROYED, old.getStatus());
            assertEquals(1, captured.size());
            MqttPublishMessage publish = (MqttPublishMessage) captured.get(0);
            assertEquals("w/expired", publish.variableHeader().topicName());
            assertEquals(1, publish.payload().readableBytes());
            assertEquals(1, publish.payload().getByte(0));
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void publishWillMergesOverlappingSubscriptions() {
        MqttConfiguration config = config();
        config.setSessionExpirySweepIntervalMillis(60_000L);
        DefaultTopicRegistry topics = new DefaultTopicRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                topics, new DefaultMessageRegistry(), null, session -> {
        });
        List<MqttMessage> captured = new ArrayList<>();
        MqttSession subscriber = new MqttSession() {
            @Override
            public boolean write(MqttMessage message, boolean retry) {
                captured.add(message);
                return true;
            }
        };
        subscriber.setClientId("sub-will-merge");
        subscriber.setStatus(SessionStatus.ONLINE);
        subscriber.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        // 匿名会话不经过 MqttConnection.init 的占位初始化，QoS1 下发需要报文标识状态
        subscriber.setAtomicInteger(new AtomicInteger(0));
        subscriber.setQos2MsgCache(new ConcurrentHashMap<>());
        subscriber.putSubscription(new Subscription("w/#", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 1));
        subscriber.putSubscription(new Subscription("w/t", MqttQoS.AT_LEAST_ONCE, false, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 2));
        topics.registrySubscribeTopic("w/#", subscriber, MqttQoS.AT_MOST_ONCE);
        topics.registrySubscribeTopic("w/t", subscriber, MqttQoS.AT_LEAST_ONCE);
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c-will-merge", false, 1)).session();
            old.setWill(MqttSession.Will.builder()
                    .willTopic("w/t")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_LEAST_ONCE)
                    .isRetain(true)
                    .build());
            old.setStatus(SessionStatus.ONLINE);
            manager.detach(first);
            old.setExpireAt(System.currentTimeMillis() - 1);

            MqttConnection second = MqttConnection.init(null, null);
            ConnectResult result = manager.connect(second, request("c-will-merge", false, 30));

            assertFalse(result.sessionPresent());
            assertEquals(SessionStatus.DESTROYED, old.getStatus());
            // 重叠订阅合并后每会话只下发一条
            assertEquals(1, captured.size());
            MqttPublishMessage publish = (MqttPublishMessage) captured.get(0);
            assertEquals("w/t", publish.variableHeader().topicName());
            assertEquals(MqttQoS.AT_LEAST_ONCE, publish.fixedHeader().qosLevel());
            assertTrue(publish.fixedHeader().isRetain());
            Set<Integer> identifiers = publish.variableHeader().properties()
                    .getProperties(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())
                    .stream()
                    .map(property -> ((MqttProperties.IntegerProperty) property).value())
                    .collect(Collectors.toSet());
            assertEquals(Set.of(1, 2), identifiers);
            MessageUtils.safeRelease(publish);
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void publishWillDispatchesToSharedMember() {
        MqttConfiguration config = config();
        config.setSessionExpirySweepIntervalMillis(60_000L);
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "w/shared");
        SharedSubscriptionDispatcher dispatcher =
                new SharedSubscriptionDispatcher(config, null, shared);
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        }, shared, dispatcher);
        List<MqttMessage> captured = new ArrayList<>();
        MqttSession subscriber = new MqttSession() {
            @Override
            public boolean write(MqttMessage message, boolean retry) {
                captured.add(message);
                return true;
            }
        };
        subscriber.setClientId("shared-will-sub");
        subscriber.setStatus(SessionStatus.ONLINE);
        subscriber.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        subscriber.putSubscription(new Subscription("$share/g/w/shared", MqttQoS.AT_MOST_ONCE,
                false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        shared.register(key, subscriber);
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection,
                    request("c-shared-will", false, 0)).session();
            session.setWill(MqttSession.Will.builder()
                    .willTopic("w/shared")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE)
                    .build());

            manager.detach(connection);

            assertEquals(1, captured.size());
            MqttPublishMessage publish = (MqttPublishMessage) captured.get(0);
            assertEquals("w/shared", publish.variableHeader().topicName());
            assertEquals(1, publish.payload().readableBytes());
            MessageUtils.safeRelease(publish);
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void publishWillDeliversToNormalAndSharedMembers() {
        MqttConfiguration config = config();
        config.setSessionExpirySweepIntervalMillis(60_000L);
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        DefaultTopicRegistry topicRegistry = new DefaultTopicRegistry();
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "w/both");
        SharedSubscriptionDispatcher dispatcher =
                new SharedSubscriptionDispatcher(config, null, shared);
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                topicRegistry, new DefaultMessageRegistry(), null, session -> {
        }, shared, dispatcher);
        List<MqttMessage> normalCaptured = new ArrayList<>();
        MqttSession normal = new MqttSession() {
            @Override
            public boolean write(MqttMessage message, boolean retry) {
                normalCaptured.add(message);
                return true;
            }
        };
        normal.setClientId("will-normal-sub");
        normal.setStatus(SessionStatus.ONLINE);
        normal.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        normal.putSubscription(new Subscription("w/both", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        topicRegistry.registrySubscribeTopic("w/both", normal, MqttQoS.AT_MOST_ONCE);
        List<MqttMessage> sharedCaptured = new ArrayList<>();
        MqttSession sharedMember = new MqttSession() {
            @Override
            public boolean write(MqttMessage message, boolean retry) {
                sharedCaptured.add(message);
                return true;
            }
        };
        sharedMember.setClientId("will-shared-sub");
        sharedMember.setStatus(SessionStatus.ONLINE);
        sharedMember.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        sharedMember.putSubscription(new Subscription("$share/g/w/both", MqttQoS.AT_MOST_ONCE,
                false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        shared.register(key, sharedMember);
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection,
                    request("c-both-will", false, 0)).session();
            session.setWill(MqttSession.Will.builder()
                    .willTopic("w/both")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE)
                    .build());

            manager.detach(connection);

            assertEquals(1, normalCaptured.size());
            assertEquals(1, sharedCaptured.size());
            MqttPublishMessage normalPublish = (MqttPublishMessage) normalCaptured.get(0);
            MqttPublishMessage sharedPublish = (MqttPublishMessage) sharedCaptured.get(0);
            assertEquals("w/both", normalPublish.variableHeader().topicName());
            assertEquals("w/both", sharedPublish.variableHeader().topicName());
            MessageUtils.safeRelease(normalPublish);
            MessageUtils.safeRelease(sharedPublish);
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void expiredWillIsNotDispatchedToSharedMember() {
        MqttConfiguration config = config();
        config.setSessionExpirySweepIntervalMillis(60_000L);
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "w/expired-shared");
        SharedSubscriptionDispatcher dispatcher =
                new SharedSubscriptionDispatcher(config, null, shared);
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        }, shared, dispatcher);
        List<MqttMessage> captured = new ArrayList<>();
        MqttSession sharedMember = new MqttSession() {
            @Override
            public boolean write(MqttMessage message, boolean retry) {
                captured.add(message);
                return true;
            }
        };
        sharedMember.setClientId("expired-will-shared-sub");
        sharedMember.setStatus(SessionStatus.ONLINE);
        sharedMember.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        sharedMember.putSubscription(new Subscription("$share/g/w/expired-shared",
                MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
        shared.register(key, sharedMember);
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection,
                    request("c-expired-shared-will", false, 0)).session();
            session.setWill(MqttSession.Will.builder()
                    .willTopic("w/expired-shared")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_MOST_ONCE)
                    .messageExpiryInterval(0)
                    .build());

            manager.detach(connection);

            assertTrue(captured.isEmpty());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void destroyClearsSessionIndexAndRegistry() {
        DefaultTopicRegistry topics = new DefaultTopicRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), new DefaultSessionRegistry(),
                topics, new DefaultMessageRegistry(), null, session -> {
        });
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection, request("c-destroy-index", false, 30)).session();
            session.putSubscription(new plus.jmqx.broker.mqtt.topic.Subscription(
                    "a/b", MqttQoS.AT_MOST_ONCE, false, false,
                    io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
            session.putSubscription(new plus.jmqx.broker.mqtt.topic.Subscription(
                    "a/+", MqttQoS.AT_MOST_ONCE, false, false,
                    io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
            topics.registrySubscribeTopic("a/b", session, MqttQoS.AT_MOST_ONCE);
            topics.registrySubscribeTopic("a/+", session, MqttQoS.AT_MOST_ONCE);

            manager.destroy(session, SessionManager.DestroyReason.DISCONNECT);

            assertTrue(topics.getSubscribesByTopic("a/b", MqttQoS.AT_MOST_ONCE).isEmpty());
            assertTrue(topics.getSubscribesByTopic("a/+", MqttQoS.AT_MOST_ONCE).isEmpty());
            assertEquals(0, session.subscriptionCount());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void publishesRetainedWillWithFullProperties() {
        MqttConfiguration config = config();
        DefaultMessageRegistry messages = new DefaultMessageRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config, new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), messages, null, session -> {
        });
        try {
            MqttConnection first = MqttConnection.init(null, null);
            MqttSession old = manager.connect(first, request("c-will-props", false, 1)).session();
            old.setWill(MqttSession.Will.builder()
                    .willTopic("w/props")
                    .willMessage(new byte[]{1})
                    .mqttQoS(MqttQoS.AT_LEAST_ONCE)
                    .isRetain(true)
                    .messageExpiryInterval(30)
                    .payloadFormat((byte) 1)
                    .contentType("text/plain")
                    .responseTopic("r/will")
                    .correlationData(new byte[]{4})
                    .userProperties(Map.of("k", "v"))
                    .build());
            old.setStatus(SessionStatus.ONLINE);
            manager.detach(first);
            old.setExpireAt(System.currentTimeMillis() - 1);

            manager.connect(MqttConnection.init(null, null), request("c-will-props", false, 30));

            List<RetainMessage> retained = messages.getRetainMessage("w/props");
            assertEquals(1, retained.size());
            RetainMessage message = retained.get(0);
            long remaining = message.getProperties().remainingSeconds(System.currentTimeMillis());
            assertTrue(remaining > 0L && remaining <= 30L);
            assertEquals(1, message.getProperties().getPayloadFormat().intValue());
            assertArrayEquals(new byte[]{4}, message.getProperties().getCorrelationData());
            assertEquals("k", message.getProperties().getUserProperties().get(0).key());
            assertEquals("v", message.getProperties().getUserProperties().get(0).value());
            assertEquals("text/plain", message.getProperties().getContentType());
            assertEquals("r/will", message.getProperties().getResponseTopic());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void destroyRemovesSharedMembership() {
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        DefaultSessionManager manager = new DefaultSessionManager(config(), new DefaultSessionRegistry(),
                new DefaultTopicRegistry(), new DefaultMessageRegistry(), null, session -> {
        }, shared);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "t/+");
        try {
            MqttConnection connection = MqttConnection.init(null, null);
            MqttSession session = manager.connect(connection,
                    request("c-shared-destroy", false, 30)).session();
            session.setStatus(SessionStatus.ONLINE);
            session.putSubscription(new Subscription("$share/g/t/+", MqttQoS.AT_LEAST_ONCE,
                    false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
            shared.register(key, session);

            manager.destroy(session, SessionManager.DestroyReason.EXPIRED);

            assertFalse(shared.hasMembers(key));
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void sharedUnsubscribeOnlyAfterLastLocalMemberDestroyed() {
        MqttConfiguration config = clusterConfig();
        DefaultSharedSubscriptionRegistry shared = new DefaultSharedSubscriptionRegistry();
        RecordingCluster cluster = new RecordingCluster();
        DefaultSessionManager manager = clusterManager(config, cluster, shared);
        SharedSubscriptionRegistry.SharedKey key =
                new SharedSubscriptionRegistry.SharedKey("g", "t/+");
        String filter = "$share/g/t/+";
        try {
            MqttSession first = manager.connect(MqttConnection.init(null, null),
                    request("c-shared-cluster-first", false, 30)).session();
            MqttSession second = manager.connect(MqttConnection.init(null, null),
                    request("c-shared-cluster-second", false, 30)).session();
            for (MqttSession session : List.of(first, second)) {
                session.setStatus(SessionStatus.ONLINE);
                session.putSubscription(new Subscription(filter, MqttQoS.AT_LEAST_ONCE,
                        false, false,
                        MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));
            }
            shared.register(key, first);
            shared.register(key, second);
            assertTrue(shared.hasMembers(key));

            manager.destroy(first, SessionManager.DestroyReason.EXPIRED);

            assertTrue(shared.hasMembers(key));
            assertTrue(unsubscribes(cluster, filter).isEmpty());

            manager.destroy(second, SessionManager.DestroyReason.EXPIRED);

            assertFalse(shared.hasMembers(key));
            List<SubscribeTopicMessage> messages = unsubscribes(cluster, filter);
            assertEquals(1, messages.size());
            assertFalse(messages.get(0).isSubscribe());
            assertEquals(filter, messages.get(0).getTopicFilter());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void normalFilterStillUnsubscribesFromCluster() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        DefaultSessionManager manager = clusterManager(config, cluster,
                new DefaultSharedSubscriptionRegistry());
        try {
            MqttSession session = manager.connect(MqttConnection.init(null, null),
                    request("c-normal-cluster", false, 30)).session();
            session.setStatus(SessionStatus.ONLINE);
            session.putSubscription(new Subscription("a/b", MqttQoS.AT_LEAST_ONCE,
                    false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));

            manager.destroy(session, SessionManager.DestroyReason.EXPIRED);

            assertEquals(1, unsubscribes(cluster, "a/b").size());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void invalidSharedFilterDoesNotUnsubscribeFromCluster() {
        MqttConfiguration config = clusterConfig();
        RecordingCluster cluster = new RecordingCluster();
        DefaultSessionManager manager = clusterManager(config, cluster,
                new DefaultSharedSubscriptionRegistry());
        try {
            MqttSession session = manager.connect(MqttConnection.init(null, null),
                    request("c-invalid-shared-cluster", false, 30)).session();
            session.setStatus(SessionStatus.ONLINE);
            session.putSubscription(new Subscription("$share/g/", MqttQoS.AT_LEAST_ONCE,
                    false, false,
                    MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));

            manager.destroy(session, SessionManager.DestroyReason.EXPIRED);

            assertTrue(unsubscribes(cluster, "$share/g/").isEmpty());
        } finally {
            manager.shutdown();
        }
    }

    /**
     * 捕获 writeAndClose 报文的假连接，用于断言 takeover 发出的 DISCONNECT
     */
    private static final class CapturingConnection extends MqttConnection {

        private final MqttSession session = new MqttSession();
        private MqttMessage outbound;

        private CapturingConnection() {
            super(null, null);
            session.setStatus(SessionStatus.INIT);
        }

        @Override
        public MqttSession currentSession() {
            return session;
        }

        @Override
        public void writeAndClose(MqttMessage mqttMessage) {
            this.outbound = mqttMessage;
        }
    }

    /**
     * 始终报告 PUBLISH 已提交的假连接，用于构造真实出站在途配额
     */
    private static final class SubmittingConnection extends MqttConnection {

        private SubmittingConnection() {
            super(null, null);
        }

        @Override
        public PublishResult sendPublish(MqttPublishMessage message) {
            MessageUtils.safeRelease(message);
            return PublishResult.SUBMITTED;
        }
    }

    /**
     * 记录集群扩散消息的假集群注册中心，用于断言退订决策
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
     * 统计离线消息保存次数的消息注册中心，用于区分“回填后又清空”与“从未回填”
     */
    private static final class CountingMessageRegistry extends DefaultMessageRegistry {

        private int saves;

        @Override
        public void saveSessionMessage(SessionMessage sessionMessage) {
            saves++;
            super.saveSessionMessage(sessionMessage);
        }
    }

}
