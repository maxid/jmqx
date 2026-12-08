package plus.jmqx.broker.mqtt.session;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import plus.jmqx.broker.config.ConnectMode;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttDisconnectInfo;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ContextHolder;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.PublishProperties;
import plus.jmqx.broker.mqtt.message.ReasonProperties;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.message.SubscribeTopicMessage;
import plus.jmqx.broker.mqtt.message.SubscriptionDelivery;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.SessionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 默认会话生命周期管理
 *
 * @author maxid
 * @since 2026/12/2
 */
@Slf4j
public class DefaultSessionManager implements SessionManager {

    private final MqttConfiguration  config;
    private final SessionRegistry    sessionRegistry;
    private final TopicRegistry      topicRegistry;
    private final MessageRegistry    messageRegistry;
    private final ClusterRegistry    clusterRegistry;
    private final SessionEventSink   eventSink;
    private final SharedSubscriptionRegistry   sharedRegistry;
    private final SharedSubscriptionDispatcher sharedDispatcher;
    private final ExpiryQueue        expiryQueue;
    private final ReentrantLock[]    locks = new ReentrantLock[256];

    public DefaultSessionManager(MqttConfiguration config, SessionRegistry sessionRegistry,
                                 TopicRegistry topicRegistry, MessageRegistry messageRegistry,
                                 ClusterRegistry clusterRegistry, SessionEventSink eventSink) {
        this(config, sessionRegistry, topicRegistry, messageRegistry, clusterRegistry, eventSink,
                new DefaultSharedSubscriptionRegistry());
    }

    public DefaultSessionManager(MqttConfiguration config, SessionRegistry sessionRegistry,
                                 TopicRegistry topicRegistry, MessageRegistry messageRegistry,
                                 ClusterRegistry clusterRegistry, SessionEventSink eventSink,
                                 SharedSubscriptionRegistry sharedRegistry) {
        this(config, sessionRegistry, topicRegistry, messageRegistry, clusterRegistry, eventSink,
                sharedRegistry,
                new SharedSubscriptionDispatcher(config, clusterRegistry, sharedRegistry));
    }

    public DefaultSessionManager(MqttConfiguration config, SessionRegistry sessionRegistry,
                                 TopicRegistry topicRegistry, MessageRegistry messageRegistry,
                                 ClusterRegistry clusterRegistry, SessionEventSink eventSink,
                                 SharedSubscriptionRegistry sharedRegistry,
                                 SharedSubscriptionDispatcher sharedDispatcher) {
        this.config = config;
        this.sessionRegistry = sessionRegistry;
        this.topicRegistry = topicRegistry;
        this.messageRegistry = messageRegistry;
        this.clusterRegistry = clusterRegistry;
        this.eventSink = eventSink;
        this.sharedRegistry = sharedRegistry;
        this.sharedDispatcher = Objects.requireNonNull(sharedDispatcher, "sharedDispatcher");
        this.expiryQueue = new ExpiryQueue(
                config.getSessionExpirySweepIntervalMillis() == null ? 1000L : config.getSessionExpirySweepIntervalMillis(),
                config.getMaxExpiryTasksPerTick() == null ? 10000 : config.getMaxExpiryTasksPerTick());
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new ReentrantLock();
        }
    }

    @Override
    public ConnectResult connect(MqttConnection connection, ConnectRequest request) {
        if (connection == null || request == null) {
            throw new IllegalArgumentException("connection and request must not be null");
        }
        if (!connection.tryReserveConnect()) {
            connection.close();
            throw new IllegalStateException("CONNECT is only allowed once per connection");
        }
        if (connection.getConnection() != null && !connection.active()) {
            throw new IllegalStateException("connection already closed");
        }
        String clientId = request.clientId();
        if (clientId == null) {
            connection.close();
            throw new IllegalArgumentException("clientId must be resolved before connect");
        }
        MqttSession candidate = connection.currentSession();
        if (candidate == null || candidate.getStatus() != SessionStatus.INIT) {
            connection.close();
            throw new IllegalStateException("CONNECT is only allowed once per connection");
        }
        ReentrantLock lock = lock(clientId);
        lock.lock();
        try {
            MqttSession existing = sessionRegistry.get(clientId);
            if (existing != null && existing.getStatus() == SessionStatus.DESTROYED) {
                existing = null;
            }
            long now = System.currentTimeMillis();
            if (existing != null && existing.getStatus() == SessionStatus.OFFLINE) {
                long expireAt = existing.getExpireAt();
                if (expireAt > 0 && expireAt != Long.MAX_VALUE && expireAt <= now) {
                    publishDueWill(existing);
                    destroyInternal(existing, DestroyReason.EXPIRED);
                    recordSessionExpiredSafely();
                    existing = null;
                } else if (existing.getWill() != null
                        && existing.getWillAt() > 0
                        && existing.getWillAt() <= now) {
                    publishDueWill(existing);
                }
            }
            if (existing != null && existing.getStatus() == SessionStatus.ONLINE) {
                ConnectMode mode = config.getConnectMode();
                long notKickSeconds = config.getNotKickSeconds() == null ? 0L : config.getNotKickSeconds();
                boolean withinProtection = mode == ConnectMode.KICK
                        && notKickSeconds > 0
                        && System.currentTimeMillis() - existing.getConnectTime() <= notKickSeconds * 1000L;
                if (mode == ConnectMode.UNIQUE || withinProtection) {
                    throw new ConnectRejectedException(
                            MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID.byteValue());
                }
            }
            if (request.cleanStart() && existing != null) {
                destroyInternal(existing, DestroyReason.CLEAN_START);
                existing = null;
            }
            MqttSession session;
            boolean sessionPresent;
            if (existing != null) {
                expiryQueue.cancel(clientId, ExpiryQueue.TaskType.SESSION_EXPIRY);
                expiryQueue.cancel(clientId, ExpiryQueue.TaskType.WILL);
                if (existing.getStatus() == SessionStatus.ONLINE) {
                    takeover(existing, connection);
                }
                connection.attach(existing);
                existing.updateFromConnect(request);
                existing.setStatus(SessionStatus.ONLINE);
                session = existing;
                sessionPresent = true;
                try {
                    MetricsManagerHolder.get().recordSessionResumed();
                } catch (Exception e) {
                    log.warn("record session resumed metric failed clientId={}", clientId, e);
                }
            } else {
                session = candidate;
                session.initFromConnect(request);
                connection.attach(session);
                sessionRegistry.registry(clientId, session);
                sessionPresent = false;
                try {
                    MetricsManagerHolder.get().recordSessionCreated();
                } catch (Exception e) {
                    log.warn("record session created metric failed clientId={}", clientId, e);
                }
            }
            long capped = capExpiry(request.protocolVersion(), request.sessionExpiryInterval());
            session.setSessionExpiryInterval(capped);
            session.setConnectSessionExpiry(request.sessionExpiryInterval());
            session.setSessionPersistent(capped > 0);
            session.setAssignedClientId(request.assignedClientId());
            session.setWill(request.will());
            session.setWillAt(0);
            session.setExpireAt(0);
            if (clusterRegistry != null) {
                try {
                    clusterRegistry.registerSession(clientId);
                } catch (Exception e) {
                    log.warn("cluster registerSession failed clientId={}", clientId, e);
                }
            }
            return new ConnectResult(session, sessionPresent, request.assignedClientId(), capped);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void disconnect(MqttSession session, byte reasonCode, Long sessionExpiryOverride, long expectedGeneration) {
        if (session == null || session.getClientId() == null) {
            return;
        }
        ReentrantLock lock = lock(session.getClientId());
        lock.lock();
        try {
            if (sessionRegistry.get(session.getClientId()) != session) {
                return;
            }
            if (expectedGeneration > 0 && session.getGeneration() != expectedGeneration) {
                return;
            }
            if (session.getStatus() != SessionStatus.ONLINE) {
                return;
            }
            applyDisconnectIntent(session, new MqttDisconnectInfo(reasonCode, sessionExpiryOverride));
            DetachReason reason = reasonCode == 0x00
                    ? DetachReason.NORMAL_DISCONNECT : DetachReason.DISCONNECT_WITH_WILL;
            detachInternal(session, reason);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void detach(MqttConnection connection) {
        if (connection == null) {
            return;
        }
        MqttSession session = connection.currentSession();
        if (session == null || session.getClientId() == null) {
            connection.close();
            return;
        }
        ReentrantLock lock = lock(session.getClientId());
        lock.lock();
        try {
            if (session.getMqttConnection() != connection) {
                return;
            }
            MqttDisconnectInfo info = connection.getDisconnectInfo();
            if (info != null) {
                applyDisconnectIntent(session, info);
                detachInternal(session, info.reasonCode() == 0x00
                        ? DetachReason.NORMAL_DISCONNECT : DetachReason.DISCONNECT_WITH_WILL);
            } else {
                detachInternal(session, DetachReason.NETWORK_CLOSED);
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void destroy(MqttSession session, DestroyReason reason) {
        if (session == null || session.getClientId() == null) {
            return;
        }
        ReentrantLock lock = lock(session.getClientId());
        lock.lock();
        try {
            destroyInternal(session, reason);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public MqttSession get(String clientId) {
        return sessionRegistry.get(clientId);
    }

    @Override
    public void requeue(MqttSession session, List<SessionMessage> messages) {
        if (session == null || session.getClientId() == null || messages == null || messages.isEmpty()) {
            return;
        }
        String clientId = session.getClientId();
        ReentrantLock lock = lock(clientId);
        lock.lock();
        try {
            if (sessionRegistry.get(clientId) != session) {
                return;
            }
            for (SessionMessage message : messages) {
                if (!clientId.equals(message.getClientId())) {
                    log.warn("requeue clientId mismatch: session={}, message={}, skip",
                            clientId, message.getClientId());
                    continue;
                }
                messageRegistry.saveSessionMessage(message);
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public int sessionCount() {
        return sessionRegistry.counts() == null ? 0 : sessionRegistry.counts();
    }

    @Override
    public void shutdown() {
        expiryQueue.dispose();
    }

    /**
     * 按 DISCONNECT 意图结算会话：0x00 清除 Will，并应用会话过期覆盖
     *
     * @param session 会话
     * @param info    DISCONNECT 意图
     */
    private void applyDisconnectIntent(MqttSession session, MqttDisconnectInfo info) {
        if (info.reasonCode() == 0x00) {
            session.setWill(null);
            session.setWillAt(0);
        }
        applyExpiryOverride(session, info.sessionExpiryOverride());
    }

    /**
     * 应用 DISCONNECT 中的会话过期覆盖
     *
     * @param session               会话
     * @param sessionExpiryOverride 会话过期秒数（可空）
     */
    private void applyExpiryOverride(MqttSession session, Long sessionExpiryOverride) {
        if (sessionExpiryOverride == null) {
            return;
        }
        if (session.getConnectSessionExpiry() == 0 && sessionExpiryOverride > 0) {
            log.warn("invalid DISCONNECT session expiry for [{}]: CONNECT had 0", session.getClientId());
            return;
        }
        session.setSessionExpiryInterval(capExpiry(session.getProtocolVersion(), sessionExpiryOverride));
        session.setSessionPersistent(session.getSessionExpiryInterval() > 0);
    }

    private void detachInternal(MqttSession session, DetachReason reason) {
        if (session.getStatus() != SessionStatus.ONLINE) {
            return;
        }
        MqttConnection current = session.getMqttConnection();
        if (current != null) {
            current.markSuperseded();
            current.detachSession();
        }
        session.setStatus(SessionStatus.OFFLINE);
        session.setGeneration(session.getGeneration() + 1);
        session.clearConnectionState();
        // 先置 OFFLINE 再转离线队列：窗口内新消息可能排在旧 pending 之前，顺序为尽力而为
        List<SessionMessage> pending = session.drainPendingForDetach();
        if (session.isSessionPersistent()) {
            requeue(session, pending);
        }

        long now = System.currentTimeMillis();
        long expirySeconds = session.getSessionExpiryInterval();
        long expiryAt = expirySeconds == Long.MAX_VALUE ? Long.MAX_VALUE : deadline(now, expirySeconds);
        session.setExpireAt(expiryAt);

        if (reason != DetachReason.NORMAL_DISCONNECT && session.getWill() != null) {
            MqttSession.Will will = session.getWill();
            long willAt = deadline(now, will.getDelaySeconds());
            if (expiryAt != Long.MAX_VALUE) {
                willAt = Math.min(willAt, expiryAt);
            }
            if (willAt <= now) {
                safePublishWill(session);
                session.setWill(null);
                session.setWillAt(0);
            } else {
                session.setWillAt(willAt);
                scheduleWill(session, willAt);
            }
        }

        if (expiryAt == Long.MAX_VALUE) {
            // v3 永不 / v5 无过期：仅保留内存会话
        } else if (expirySeconds == 0) {
            if (session.getWill() != null) {
                safePublishWill(session);
                session.setWill(null);
                session.setWillAt(0);
            }
            destroyInternal(session, DestroyReason.DISCONNECT);
        } else {
            scheduleExpiry(session, expiryAt);
        }

        notifyClosed(session);
        decrementConnectionsSafely(session);
    }

    private void scheduleExpiry(MqttSession session, long deadline) {
        String clientId = session.getClientId();
        long generation = session.getGeneration();
        expiryQueue.schedule(clientId, ExpiryQueue.TaskType.SESSION_EXPIRY, deadline, () -> {
            ReentrantLock lock = lock(clientId);
            lock.lock();
            try {
                if (session.getGeneration() != generation
                        || session.getStatus() != SessionStatus.OFFLINE
                        || sessionRegistry.get(clientId) != session) {
                    return;
                }
                try {
                    if (session.getWill() != null) {
                        safePublishWill(session);
                        session.setWill(null);
                        session.setWillAt(0);
                    }
                } finally {
                    try {
                        destroyInternal(session, DestroyReason.EXPIRED);
                    } finally {
                        MetricsManagerHolder.get().recordSessionExpired();
                    }
                }
            } finally {
                lock.unlock();
            }
        });
    }

    private void scheduleWill(MqttSession session, long deadline) {
        String clientId = session.getClientId();
        long generation = session.getGeneration();
        expiryQueue.schedule(clientId, ExpiryQueue.TaskType.WILL, deadline, () -> {
            ReentrantLock lock = lock(clientId);
            lock.lock();
            try {
                if (session.getGeneration() != generation
                        || session.getStatus() != SessionStatus.OFFLINE
                        || sessionRegistry.get(clientId) != session) {
                    return;
                }
                if (session.getWill() != null) {
                    safePublishWill(session);
                    session.setWill(null);
                    session.setWillAt(0);
                }
            } finally {
                lock.unlock();
            }
        });
    }

    private void publishDueWill(MqttSession session) {
        if (session.getWill() != null) {
            safePublishWill(session);
            session.setWill(null);
        }
        session.setWillAt(0);
    }

    private void publishWill(MqttSession session) {
        MqttSession.Will will = session.getWill();
        if (will == null || will.getWillTopic() == null) {
            return;
        }
        MqttQoS willQoS = will.getMqttQoS() == null ? MqttQoS.AT_MOST_ONCE : will.getMqttQoS();
        long publishedAt = System.currentTimeMillis();
        PublishProperties willProperties = PublishProperties.fromWill(will, publishedAt);
        boolean expired = willProperties.expired(publishedAt);
        byte[] payload = will.getWillMessage() == null ? new byte[0] : will.getWillMessage();
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, willQoS, will.isRetain(),
                0, will.getWillTopic(), Unpooled.wrappedBuffer(payload),
                willProperties.toDeliveryProperties(publishedAt, null));
        try {
            if (messageRegistry != null && will.isRetain() && !expired) {
                messageRegistry.saveRetainMessage(RetainMessage.of(source, willProperties));
            }
            if (expired) {
                MetricsManagerHolder.get().recordDroppedMessage("message_expired");
                return;
            }
            Set<SubscribeTopic> targets = topicRegistry.getSubscribesByTopic(
                    will.getWillTopic(), willQoS);
            if (targets.isEmpty()) {
                log.debug("no normal subscribers for will topic [{}], skip normal fan-out",
                        will.getWillTopic());
            } else {
                List<SubscriptionDelivery.Delivery> deliveries = SubscriptionDelivery.plan(
                        targets, session.getClientId(), willQoS, will.isRetain());
                for (SubscriptionDelivery.Delivery delivery : deliveries) {
                    MqttSession subscriber = delivery.session();
                    SessionStatus status = subscriber.getStatus();
                    if (status != SessionStatus.ONLINE) {
                        continue;
                    }
                    int packetId = delivery.packetId();
                    if (delivery.qos().value() > 0 && packetId <= 0) {
                        packetId = subscriber.generateMessageId();
                        if (packetId < 0) {
                            continue;
                        }
                    }
                    MqttPublishMessage message = MessageUtils.wrapPublishMessage(source,
                            delivery.qos(), packetId, subscriber.getProtocolVersion(),
                            delivery.retain(), delivery.extraProperties(),
                            willProperties.expiryAtMillis(), publishedAt);
                    subscriber.write(message, delivery.qos().value() > 0);
                }
            }
            sharedDispatcher.dispatch(source, session, willProperties,
                    willProperties.expiryAtMillis(), false);
        } finally {
            MessageUtils.safeRelease(source);
            if (!expired) {
                MetricsManagerHolder.get().recordWillPublished();
            }
        }
    }

    private void takeover(MqttSession session, MqttConnection newConnection) {
        MqttConnection old = session.getMqttConnection();
        if (old == null || old == newConnection) {
            return;
        }
        old.markSuperseded();
        old.detachSession();
        session.setGeneration(session.getGeneration() + 1);
        // 接管窗口内先标记 OFFLINE，fan-out 走离线队列；新连接 attach 后由 CONNACK 后的补发送达
        session.setStatus(SessionStatus.OFFLINE);
        // 旧连接在途消息转为待续传，新连接 CONNACK 后按原 Packet Identifier 恢复
        session.clearConnectionState();
        session.clearOutboundInflight();
        session.setWill(null);
        session.setWillAt(0);
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()) {
            byte reasonCode = MqttReasonCodes.Disconnect.SESSION_TAKEN_OVER.byteValue();
            MqttProperties diagnostics = ReasonProperties.buildAlways(
                    session.getProtocolVersion(), reasonCode & 0xFF, config);
            old.writeAndClose(MqttMessageBuilder.disconnectMessage(reasonCode, diagnostics));
        } else {
            old.close();
        }
        notifyClosed(session);
        decrementConnectionsSafely(session);
    }

    private void destroyInternal(MqttSession session, DestroyReason reason) {
        if (session.getStatus() == SessionStatus.DESTROYED) {
            return;
        }
        String clientId = session.getClientId();
        boolean registered = sessionRegistry.get(clientId) == session;
        expiryQueue.cancel(clientId, ExpiryQueue.TaskType.SESSION_EXPIRY);
        expiryQueue.cancel(clientId, ExpiryQueue.TaskType.WILL);

        MqttConnection current = session.getMqttConnection();
        boolean wasOnline = session.getStatus() == SessionStatus.ONLINE;
        if (current != null && wasOnline
                && (reason == DestroyReason.CLEAN_START || reason == DestroyReason.CLUSTER_CLOSE)) {
            // Clean Start / 集群取代在线旧连接：按协议先发 DISCONNECT 0x8E（内部已计指标与事件）
            takeover(session, null);
            wasOnline = false;
        } else {
            if (current != null) {
                current.markSuperseded();
                current.detachSession();
                session.setWill(null);
                session.setWillAt(0);
                current.close();
            }
            session.setGeneration(session.getGeneration() + 1);
        }
        session.setMqttConnection(null);
        session.setConnection(null);

        sessionRegistry.close(session);
        Set<String> topicFilters = session.subscriptionFilters();
        topicRegistry.clear(session);
        session.setStatus(SessionStatus.DESTROYED);
        sharedRegistry.removeSession(session);
        session.clearSubscriptions();
        if (registered) {
            topicFilters.forEach(this::clusterUnsubscribeIfNeeded);
            // 取出并清空离线队列
            messageRegistry.getSessionMessage(clientId);
            if (clusterRegistry != null) {
                clusterRegistry.unregisterSession(clientId);
            }
        }
        session.setWill(null);
        session.setWillAt(0);
        session.setStatus(SessionStatus.DESTROYED);
        session.clearOutbound();
        session.clearConnectionState();

        if (wasOnline) {
            notifyClosed(session);
            decrementConnectionsSafely(session);
        }
        log.info("mqtt session destroyed clientId={} reason={}", clientId, reason);
    }

    /**
     * 按 filter 类型决定是否发送集群退订。
     * <p>
     * 共享 filter 仅在本节点已无成员时退订；普通 filter 保持既有行为。
     *
     * @param topicFilter 完整主题过滤器
     */
    private void clusterUnsubscribeIfNeeded(String topicFilter) {
        SharedTopicFilter.Status status = SharedTopicFilter.status(topicFilter);
        if (status == SharedTopicFilter.Status.INVALID) {
            return;
        }
        if (status == SharedTopicFilter.Status.SHARED) {
            SharedTopicFilter.Parsed parsed = SharedTopicFilter.parse(topicFilter);
            if (parsed != null && sharedRegistry.hasMembers(
                    new SharedSubscriptionRegistry.SharedKey(
                            parsed.shareName(), parsed.baseFilter()))) {
                return;
            }
        }
        clusterUnsubscribe(topicFilter);
    }

    private void clusterUnsubscribe(String topicFilter) {
        if (clusterRegistry == null) {
            return;
        }
        MqttConfiguration.ClusterConfig clusterConfig = config.getClusterConfig();
        if (clusterConfig == null || !clusterConfig.isEnabled()) {
            return;
        }
        SubscribeTopicMessage message = new SubscribeTopicMessage(clusterConfig.getClusterId(), topicFilter, false);
        SchedulerTasks.subscribeOnCluster(contextHolder(),
                clusterRegistry.spreadPublishMessage(new ClusterMessage(message, ClusterMessage.ClusterEvent.SUBSCRIBE)))
                .subscribe();
    }

    private ContextHolder contextHolder() {
        return NamespaceContextHolder.get(config.getClusterConfig().getNamespace(),
                config.getClusterConfig().getNode());
    }

    private void safePublishWill(MqttSession session) {
        try {
            publishWill(session);
        } catch (Exception e) {
            log.warn("publish will failed clientId={}", session.getClientId(), e);
        }
    }

    private void recordSessionExpiredSafely() {
        try {
            MetricsManagerHolder.get().recordSessionExpired();
        } catch (Exception e) {
            log.warn("record session expired metric failed", e);
        }
    }

    private void decrementConnectionsSafely(MqttSession session) {
        if (session == null || !session.isConnectionCounted()) {
            return;
        }
        session.setConnectionCounted(false);
        try {
            MetricsManagerHolder.get().decrementConnections();
        } catch (Exception e) {
            log.warn("decrement connections metric failed", e);
        }
    }

    private void notifyClosed(MqttSession session) {
        if (eventSink == null) {
            return;
        }
        try {
            eventSink.onClosed(session);
        } catch (Exception e) {
            log.warn("session event sink error clientId={}", session.getClientId(), e);
        }
    }

    private long deadline(long now, long seconds) {
        if (seconds <= 0) {
            return now;
        }
        if (seconds >= (Long.MAX_VALUE - now) / 1000L) {
            return Long.MAX_VALUE;
        }
        return now + seconds * 1000L;
    }

    private long capExpiry(byte protocolVersion, long requested) {
        if (protocolVersion != MqttVersion.MQTT_5.protocolLevel()) {
            return requested;
        }
        Long max = config.getMaxSessionExpiryInterval();
        if (max != null && max > 0 && requested != Long.MAX_VALUE && requested > max) {
            return max;
        }
        return requested;
    }

    private ReentrantLock lock(String clientId) {
        int hash = clientId == null ? 0 : clientId.hashCode();
        return locks[Math.floorMod(hash, locks.length)];
    }

}
