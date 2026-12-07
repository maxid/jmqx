package plus.jmqx.broker;

import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.auth.AuthManager;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.context.ContextHolder;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.dispatch.PlatformDispatcher;
import plus.jmqx.broker.mqtt.transport.Transport;
import plus.jmqx.broker.mqtt.transport.impl.MqttTransport;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;

/**
 * 服务入口
 *
 * @author maxid
 * @since 2025/4/8 17:32
 */
@Slf4j
@ToString
public class Bootstrap {

    private static final Sinks.One<Void>    START_ONLY_MQTT = Sinks.one();
    private final        List<Transport<?>> transports      = new ArrayList<>();
    private final        MqttConfiguration  config;
    private final        AclManager         aclManager;
    private final        AuthManager        authManager;
    private final        PlatformDispatcher platformDispatcher;
    private final        List<EnhancedAuthProvider> enhancedAuthProviders;
    private volatile     ContextHolder      holder;

    /**
     * 创建服务入口
     *
     * @param config             MQTT 配置
     * @param aclManager         ACL 管理器
     * @param authManager        鉴权管理器
     * @param platformDispatcher 平台分发器
     */
    public Bootstrap(MqttConfiguration config, AclManager aclManager,
                     AuthManager authManager, PlatformDispatcher platformDispatcher) {
        this(config, aclManager, authManager, platformDispatcher, null);
    }

    /**
     * 创建服务入口（显式增强认证 Provider）
     *
     * @param config                MQTT 配置
     * @param aclManager            ACL 管理器
     * @param authManager           鉴权管理器
     * @param platformDispatcher    平台分发器
     * @param enhancedAuthProviders 增强认证 Provider 列表；null 表示 SPI 发现
     */
    public Bootstrap(MqttConfiguration config, AclManager aclManager,
                     AuthManager authManager, PlatformDispatcher platformDispatcher,
                     List<EnhancedAuthProvider> enhancedAuthProviders) {
        this.config = config;
        this.aclManager = aclManager;
        this.authManager = authManager;
        this.platformDispatcher = platformDispatcher;
        this.enhancedAuthProviders = enhancedAuthProviders;
    }

    /**
     * 创建服务入口（配置 + Provider 列表）
     *
     * @param config                MQTT 配置
     * @param enhancedAuthProviders 增强认证 Provider 列表
     */
    public Bootstrap(MqttConfiguration config,
                     List<EnhancedAuthProvider> enhancedAuthProviders) {
        this(config, null, null, null, enhancedAuthProviders);
    }

    /**
     * 创建服务入口（配置 + 鉴权 + Provider 列表）
     *
     * @param config                MQTT 配置
     * @param authManager           鉴权管理器
     * @param enhancedAuthProviders 增强认证 Provider 列表
     */
    public Bootstrap(MqttConfiguration config, AuthManager authManager,
                     List<EnhancedAuthProvider> enhancedAuthProviders) {
        this(config, null, authManager, null, enhancedAuthProviders);
    }

    /**
     * 创建服务入口（仅配置）
     *
     * @param config MQTT 配置
     */
    public Bootstrap(MqttConfiguration config) {
        this(config, null, null, null);
    }

    /**
     * 创建服务入口（配置 + ACL）
     *
     * @param config     MQTT 配置
     * @param aclManager ACL 管理器
     */
    public Bootstrap(MqttConfiguration config, AclManager aclManager) {
        this(config, aclManager, null, null);
    }

    /**
     * 创建服务入口（配置 + 鉴权）
     *
     * @param config      MQTT 配置
     * @param authManager 鉴权管理器
     */
    public Bootstrap(MqttConfiguration config, AuthManager authManager) {
        this(config, null, authManager, null);
    }

    /**
     * 创建服务入口（配置 + 平台分发器）
     *
     * @param config             MQTT 配置
     * @param platformDispatcher 平台分发器
     */
    public Bootstrap(MqttConfiguration config, PlatformDispatcher platformDispatcher) {
        this(config, null, null, platformDispatcher);
    }

    /**
     * 创建服务入口（配置 + ACL + 鉴权）
     *
     * @param config      MQTT 配置
     * @param aclManager  ACL 管理器
     * @param authManager 鉴权管理器
     */
    public Bootstrap(MqttConfiguration config, AclManager aclManager, AuthManager authManager) {
        this(config, aclManager, authManager, null);
    }

    /**
     * 启动服务
     *
     * @return 服务
     * @throws Exception 启动异常
     */
    public Mono<Bootstrap> start() throws Exception {
        ContextHolder holder = contextHolder();
        this.holder = holder;
        holder.setAclManager(aclManager);
        holder.setAuthManager(authManager);
        holder.setEnhancedAuthProviders(enhancedAuthProviders);
        int dispatchThreads = SchedulerTasks.resolveSize(
                config.getDispatchThreadSize(), config.getBusinessThreadSize());
        int dispatchQueue = SchedulerTasks.resolveSize(
                config.getDispatchQueueSize(), config.getBusinessQueueSize());
        holder.setDispatchScheduler(Schedulers.newBoundedElastic(
                dispatchThreads,
                dispatchQueue,
                "jmqx-dispatch"
        ));
        int clusterDefaultThreads = Math.max(Runtime.getRuntime().availableProcessors() * 2, 8);
        int clusterThreads = SchedulerTasks.resolveSize(config.getClusterThreadSize(), clusterDefaultThreads);
        int clusterQueue = SchedulerTasks.resolveSize(config.getClusterQueueSize(), config.getBusinessQueueSize());
        holder.setClusterScheduler(Schedulers.newBoundedElastic(
                clusterThreads,
                clusterQueue,
                "jmqx-cluster"
        ));
        holder.setPlatformDispatcher(platformDispatcher);
        return startMqtt(config)
                .then(startMqtts(config))
                .then(startWs(config))
                .then(startWss(config))
                .thenReturn(this)
                .doOnSuccess(bootstrap -> {
                });

    }

    /**
     * 启动服务，并阻塞
     *
     * @throws Exception 启动异常
     */
    public void startAwait() throws Exception {
        this.start().doOnError(err -> {
            log.error("bootstrap server start error", err);
            START_ONLY_MQTT.tryEmitEmpty();
        }).subscribe();
        START_ONLY_MQTT.asMono().block();
    }

    /**
     * 关闭服务
     * <p>
     * 仅关闭本实例启动时持有的上下文；未启动或启动失败时为空操作。
     * 传输先于会话调度关闭，关闭过程为 best-effort。
     */
    public void shutdown() {
        for (Transport<?> transport : transports) {
            try {
                transport.dispose();
            } catch (Exception e) {
                log.warn("transport dispose failed: {}", transport, e);
            }
        }
        ContextHolder holder = this.holder;
        if (holder == null) {
            return;
        }
        ReceiveContext<?> context = holder.getContext();
        if (context != null) {
            context.shutdown();
        }
        disposeScheduler(holder.getDispatchScheduler());
        disposeScheduler(holder.getClusterScheduler());
        disposeScheduler(holder.getPublishScheduler());
        disposeScheduler(holder.getControlScheduler());
    }

    private static void disposeScheduler(Scheduler scheduler) {
        if (scheduler != null) {
            scheduler.dispose();
        }
    }

    /**
     * 启用 Mqtt 服务
     *
     * @param config 配置
     * @return Mono
     */
    private Mono<Void> startMqtt(MqttConfiguration config) {
        if (config.getPort() > 0) {
            return MqttTransport.startMqtt(config)
                    .start()
                    .doOnSuccess(transports::add)
                    .doOnError(err -> log.error("start mqtt error", err))
                    .then();
        }
        return Mono.empty();
    }

    /**
     * 启用 Mqtts 服务
     *
     * @param config 配置
     * @return Mono
     */
    private Mono<Void> startMqtts(MqttConfiguration config) {
        if (config.getSslEnable() && config.getSecurePort() > 0) {
            return MqttTransport.startMqtts(config)
                    .start()
                    .doOnSuccess(transports::add)
                    .doOnError(err -> log.error("start mqtts error", err))
                    .then();
        }
        return Mono.empty();
    }

    /**
     * 启用 Mqtt-Ws 服务
     *
     * @param config 配置
     * @return Mono
     */
    private Mono<Void> startWs(MqttConfiguration config) {
        if (config.getWebsocketPort() > 0) {
            return MqttTransport.startMqttWs(config)
                    .start()
                    .doOnSuccess(transports::add)
                    .doOnError(err -> log.error("start mqtt ws error", err))
                    .then();
        }
        return Mono.empty();
    }

    /**
     * 启用 Mqtt-Wss 服务
     *
     * @param config 配置
     * @return Mono
     */
    private Mono<Void> startWss(MqttConfiguration config) {
        if (config.getSslEnable() && config.getWebsocketSecurePort() > 0) {
            return MqttTransport.startMqttWss(config)
                    .start()
                    .doOnSuccess(transports::add)
                    .doOnError(err -> log.error("start mqtt wss error", err))
                    .then();
        }
        return Mono.empty();
    }

    /**
     * 上下文
     *
     * @return 上下文
     */
    private ContextHolder contextHolder() throws Exception {
        String namespace = config.getClusterConfig().getNamespace();
        String node = config.getClusterConfig().getNode();
        NamespaceContextHolder.checkNamespace(namespace, node);
        return NamespaceContextHolder.get(namespace, node);
    }

}
