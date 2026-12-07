package plus.jmqx.broker.mqtt.context;

import io.netty.handler.traffic.GlobalChannelTrafficShapingHandler;
import io.netty.handler.traffic.GlobalTrafficShapingHandler;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.acl.AclExecutor;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.acl.impl.DefaultAclManager;
import plus.jmqx.broker.auth.AuthExecutor;
import plus.jmqx.broker.auth.AuthManager;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthExecutor;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthRegistry;
import plus.jmqx.broker.auth.impl.DefaultAuthManager;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.cluster.impl.DefaultClusterRegistry;
import plus.jmqx.broker.config.Configuration;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.channel.traffic.TrafficHandlerLoader;
import plus.jmqx.broker.mqtt.channel.traffic.impl.CacheTrafficHandlerLoader;
import plus.jmqx.broker.mqtt.channel.traffic.impl.LazyTrafficHandlerLoader;
import plus.jmqx.broker.mqtt.message.MessageDispatcher;
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.message.dispatch.ConnectionLostMessage;
import plus.jmqx.broker.mqtt.message.dispatch.PlatformDispatcher;
import plus.jmqx.broker.mqtt.message.impl.MqttMessageDispatcher;
import plus.jmqx.broker.mqtt.registry.EventRegistry;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.SessionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSessionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.Event;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.DefaultSessionManager;
import plus.jmqx.broker.mqtt.session.SessionManager;
import plus.jmqx.broker.mqtt.transport.Transport;
import reactor.netty.resources.LoopResources;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * 上下文抽象
 *
 * @author maxid
 * @since 2025/4/10 18:14
 */
@Slf4j
@Getter
@Setter
public abstract class AbstractReceiveContext<T extends Configuration> implements ReceiveContext<T> {

    /**
     * 配置信息
     */
    private final T                    configuration;
    /**
     * 传输服务
     */
    private final Transport<T>         transport;
    /**
     * NioEventLoop 配置
     */
    private final LoopResources        loopResources;
    /**
     * 流控配置
     */
    private final TrafficHandlerLoader trafficHandlerLoader;
    /**
     * ACK 消息确认机制管理
     */
    private final TimeAckManager       timeAckManager;
    /**
     * MQTT 消息处理适配器
     */
    private final MessageDispatcher    messageDispatcher;
    /**
     * 集群注册中心
     */
    private final ClusterRegistry      clusterRegistry;
    /**
     * 事件注册中心
     */
    private final EventRegistry        eventRegistry;
    /**
     * MQTT 会话注册中心
     */
    private final SessionRegistry      sessionRegistry;
    /**
     * MQTT 主题注册中心
     */
    private final TopicRegistry        topicRegistry;
    /**
     * MQTT 消息注册中心
     */
    private final MessageRegistry      messageRegistry;
    /**
     * 共享订阅注册表
     */
    private final SharedSubscriptionRegistry   sharedSubscriptionRegistry;
    /**
     * 共享订阅分发器
     */
    private final SharedSubscriptionDispatcher sharedSubscriptionDispatcher;
    /**
     * MQTT 主题访问控制管理
     */
    private final AclManager           aclManager;
    /**
     * MQTT 主题访问控制执行器
     */
    private final AclExecutor          aclExecutor;
    /**
     * MQTT 认证管理
     */
    private final AuthManager          authManager;
    /**
     * MQTT 认证执行器
     */
    private final AuthExecutor         authExecutor;
    /**
     * 增强认证 Provider 注册表
     */
    private final EnhancedAuthRegistry   enhancedAuthRegistry;
    /**
     * 增强认证卸载执行器
     */
    private final EnhancedAuthExecutor   enhancedAuthExecutor;
    /**
     * 会话生命周期管理
     */
    private final SessionManager       sessionManager;

    /**
     * 创建接收上下文并初始化各组件
     *
     * @param config    配置
     * @param transport 传输实现
     */
    public AbstractReceiveContext(T config, Transport<T> transport) {
        this.configuration = config;
        this.transport = transport;
        this.loopResources = LoopResources.create("jmqx-event-loop", config.getBossThreadSize(),
                config.getWorkThreadSize(), true);
        this.trafficHandlerLoader = trafficHandlerLoader();
        this.timeAckManager = new TimeAckManager(20, TimeUnit.MILLISECONDS, 50);
        this.messageDispatcher = messageDispatcher();
        this.clusterRegistry = clusterRegistry();
        this.eventRegistry = eventRegistry();
        this.sessionRegistry = sessionRegistry();
        this.topicRegistry = topicRegistry();
        this.sharedSubscriptionRegistry = new DefaultSharedSubscriptionRegistry();
        this.sharedSubscriptionDispatcher = new SharedSubscriptionDispatcher(
                configuration instanceof MqttConfiguration mqttConfiguration ? mqttConfiguration : null,
                this.clusterRegistry, this.sharedSubscriptionRegistry);
        this.messageRegistry = messageRegistry();
        this.aclManager = aclManager();
        this.aclExecutor = aclExecutor();
        this.authManager = authManager();
        this.authExecutor = authExecutor();
        this.enhancedAuthRegistry = enhancedAuthRegistry();
        this.enhancedAuthExecutor = new EnhancedAuthExecutor(configuration,
                enhancedAuthTimeoutSeconds());
        this.sessionManager = sessionManager();
    }

    /**
     * 分发生命周期事件到平台分发器
     *
     * @param consumer 分发回调
     */
    @Override
    public void dispatch(Consumer<PlatformDispatcher> consumer) {
        Optional.ofNullable(contextHolder().getPlatformDispatcher()).ifPresent(consumer);
    }

    /**
     * 创建流控处理器加载器
     *
     * @return 流控加载器
     */
    private TrafficHandlerLoader trafficHandlerLoader() {
        if (configuration.getGlobalReadWriteSize() == null && configuration.getChannelReadWriteSize() == null) {
            return new CacheTrafficHandlerLoader(new GlobalTrafficShapingHandler(
                    this.loopResources.onServer(true).next(),
                    60 * 1000
            ));
        } else if (configuration.getChannelReadWriteSize() == null) {
            String[] limits = configuration.getGlobalReadWriteSize().split(",");
            return new CacheTrafficHandlerLoader(new GlobalTrafficShapingHandler(
                    this.loopResources.onServer(true),
                    Long.parseLong(limits[1]),
                    Long.parseLong(limits[0]),
                    60 * 1000
            ));
        } else if (configuration.getGlobalReadWriteSize() == null) {
            String[] limits = configuration.getChannelReadWriteSize().split(",");
            return new LazyTrafficHandlerLoader(() -> new GlobalTrafficShapingHandler(
                    this.loopResources.onServer(true),
                    Long.parseLong(limits[1]), Long.parseLong(limits[0]),
                    60 * 1000
            ));
        } else {
            String[] globalLimits = configuration.getGlobalReadWriteSize().split(",");
            String[] channelLimits = configuration.getChannelReadWriteSize().split(",");
            return new CacheTrafficHandlerLoader(new GlobalChannelTrafficShapingHandler(
                    this.loopResources.onServer(true),
                    Long.parseLong(globalLimits[1]),
                    Long.parseLong(globalLimits[0]),
                    Long.parseLong(channelLimits[1]),
                    Long.parseLong(channelLimits[0]),
                    60 * 1000
            ));
        }
    }

    /**
     * 创建消息分发器
     *
     * @return 消息分发器
     */
    private MessageDispatcher messageDispatcher() {
        Integer tSize = configuration.getBusinessThreadSize();
        Integer qSize = configuration.getBusinessQueueSize();
        return Optional.ofNullable(MessageDispatcher.INSTANCE)
                .orElse(new MqttMessageDispatcher(configuration, tSize, qSize)).proxy();
    }

    /**
     * 创建集群注册中心
     *
     * @return 集群注册中心
     */
    private ClusterRegistry clusterRegistry() {
        ClusterRegistry instance = configuration.getClusterConfig().isEnabled() ? ClusterRegistry.getInstance() : null;
        return Optional.ofNullable(instance).orElseGet(DefaultClusterRegistry::new);
    }

    /**
     * 创建事件注册中心
     *
     * @return 事件注册中心
     */
    private EventRegistry eventRegistry() {
        return Event::sender;
    }

    /**
     * 创建会话注册中心
     *
     * @return 会话注册中心
     */
    private SessionRegistry sessionRegistry() {
        DefaultSessionRegistry registry = (DefaultSessionRegistry) Optional.ofNullable(SessionRegistry.INSTANCE)
                .orElseGet(DefaultSessionRegistry::new);
        // 配置最大连接数
        if (configuration instanceof MqttConfiguration mqttConfig
                && mqttConfig.getMaxConnections() != null && mqttConfig.getMaxConnections() > 0) {
            registry.setMaxConnections(mqttConfig.getMaxConnections());
        }
        return registry;
    }

    /**
     * 创建主题注册中心
     *
     * @return 主题注册中心
     */
    private TopicRegistry topicRegistry() {
        return Optional.ofNullable(TopicRegistry.INSTANCE).orElse(new DefaultTopicRegistry());
    }

    /**
     * 创建消息注册中心
     *
     * @return 消息注册中心
     */
    private MessageRegistry messageRegistry() {
        DefaultMessageRegistry registry = (DefaultMessageRegistry) Optional.ofNullable(MessageRegistry.INSTANCE)
                .orElseGet(DefaultMessageRegistry::new);
        if (configuration instanceof MqttConfiguration mqttConfig) {
            if (mqttConfig.getMaxOfflineQueueSize() != null && mqttConfig.getMaxOfflineQueueSize() > 0) {
                registry.setMaxOfflineQueueSize(mqttConfig.getMaxOfflineQueueSize());
            }
            if (mqttConfig.getMaxTotalOfflineMessages() != null && mqttConfig.getMaxTotalOfflineMessages() > 0) {
                registry.setMaxTotalOfflineMessages(mqttConfig.getMaxTotalOfflineMessages());
            }
            if (mqttConfig.getMaxRetainMessageCount() != null && mqttConfig.getMaxRetainMessageCount() > 0) {
                registry.setMaxRetainMessageCount(mqttConfig.getMaxRetainMessageCount());
            }
        }
        return registry;
    }

    /**
     * 创建主题访问控制管理器
     *
     * @return ACL 管理器
     */
    private AclManager aclManager() {
        return Optional.ofNullable(contextHolder().getAclManager())
                .orElse(Optional.ofNullable(AclManager.INSTANCE).orElseGet(DefaultAclManager::new));
    }

    /**
     * 创建主题访问控制执行器
     *
     * @return ACL 执行器
     */
    private AclExecutor aclExecutor() {
        return new AclExecutor(aclManager, configuration);
    }

    /**
     * 创建认证管理器
     *
     * @return 认证管理器
     */
    private AuthManager authManager() {
        return Optional.ofNullable(contextHolder().getAuthManager())
                .orElse(Optional.ofNullable(AuthManager.INSTANCE).orElseGet(DefaultAuthManager::new));
    }

    /**
     * 获取上下文持有器
     *
     * @return 上下文持有器
     */
    protected ContextHolder contextHolder() {
        return NamespaceContextHolder.get(configuration.getClusterConfig().getNamespace(),
                configuration.getClusterConfig().getNode());
    }

    /**
     * 创建认证执行器
     *
     * @return 认证执行器
     */
    private AuthExecutor authExecutor() {
        return new AuthExecutor(authManager, configuration);
    }

    /**
     * 创建增强认证注册表
     *
     * @return 注册表
     */
    private EnhancedAuthRegistry enhancedAuthRegistry() {
        List<EnhancedAuthProvider> providers = contextHolder().getEnhancedAuthProviders();
        return providers == null ? EnhancedAuthRegistry.load() : new EnhancedAuthRegistry(providers);
    }

    /**
     * 增强认证超时秒数
     *
     * @return 超时秒数
     */
    private int enhancedAuthTimeoutSeconds() {
        if (configuration instanceof MqttConfiguration mqttConfig
                && mqttConfig.getEnhancedAuthTimeoutSeconds() != null
                && mqttConfig.getEnhancedAuthTimeoutSeconds() > 0) {
            return (int) Math.min(mqttConfig.getEnhancedAuthTimeoutSeconds(), Integer.MAX_VALUE);
        }
        return 30;
    }

    /**
     * 创建会话生命周期管理
     *
     * @return 会话管理器
     */
    protected SessionManager sessionManager() {
        if (!(configuration instanceof MqttConfiguration mqttConfiguration)) {
            return null;
        }
        return new DefaultSessionManager(mqttConfiguration, sessionRegistry, topicRegistry,
                messageRegistry, clusterRegistry, session -> {
                    eventRegistry.registry(Event.CLOSE, session, null, this);
                    dispatch(dispatcher -> dispatcher.onConnectionLost(ConnectionLostMessage.builder()
                                    .clientId(session.getClientId())
                                    .username(session.getUsername())
                                    .status(SessionStatus.OFFLINE)
                                    .build())
                            .subscribeOn(contextHolder().getDispatchScheduler())
                            .subscribe());
                }, sharedSubscriptionRegistry, sharedSubscriptionDispatcher);
    }

    /**
     * 获取会话生命周期管理
     *
     * @return 会话管理器
     */
    @Override
    public SessionManager getSessionManager() {
        return sessionManager;
    }

    /**
     * 关闭上下文资源
     */
    @Override
    public void shutdown() {
        runQuietly("session manager shutdown", () -> {
            if (sessionManager != null) {
                sessionManager.shutdown();
            }
        });
        runQuietly("cluster shutdown", () -> {
            if (clusterRegistry != null) {
                clusterRegistry.shutdown().subscribe(v -> {
                }, e -> log.warn("cluster shutdown failed", e));
            }
        });
        runQuietly("time ack manager stop", () -> {
            if (timeAckManager != null) {
                timeAckManager.stop();
            }
        });
        runQuietly("traffic handler release", () -> {
            if (trafficHandlerLoader != null) {
                trafficHandlerLoader.release();
            }
        });
        runQuietly("auth executor shutdown", () -> {
            if (authExecutor != null) {
                authExecutor.shutdown();
            }
        });
        runQuietly("enhanced auth executor shutdown", () -> {
            if (enhancedAuthExecutor != null) {
                enhancedAuthExecutor.shutdown();
            }
        });
        runQuietly("acl executor shutdown", () -> {
            if (aclExecutor != null) {
                aclExecutor.shutdown();
            }
        });
        runQuietly("loop resources dispose", () -> {
            if (loopResources != null) {
                loopResources.dispose();
            }
        });
    }

    /**
     * 执行资源释放动作，异常仅记录日志，避免中断后续释放
     *
     * @param name   动作名称（用于日志）
     * @param action 释放动作
     */
    private void runQuietly(String name, Runnable action) {
        try {
            action.run();
        } catch (Exception e) {
            log.warn("{} failed", name, e);
        }
    }

}
