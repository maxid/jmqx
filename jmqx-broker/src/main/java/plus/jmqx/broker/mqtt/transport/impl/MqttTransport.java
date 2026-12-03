package plus.jmqx.broker.mqtt.transport.impl;

import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.context.ContextHolder;
import plus.jmqx.broker.mqtt.context.MqttReceiveContext;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.transport.Transport;
import plus.jmqx.broker.mqtt.transport.receiver.Receiver;
import plus.jmqx.broker.mqtt.transport.receiver.impl.MqttReceiver;
import plus.jmqx.broker.mqtt.transport.receiver.impl.MqttWsReceiver;
import plus.jmqx.broker.mqtt.transport.receiver.impl.MqttWssReceiver;
import plus.jmqx.broker.mqtt.transport.receiver.impl.MqttsReceiver;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;

import java.util.Optional;

/**
 * MQTT服务器协议实现
 *
 * @author maxid
 * @since 2025/4/8 17:31
 */
@Slf4j
public class MqttTransport implements Transport<MqttConfiguration> {

    private final Receiver          receiver;
    private final MqttConfiguration configuration;
    private final Thread            shutdownHook;
    private volatile DisposableServer disposableServer;

    /**
     * 构造 MQTT 传输实现
     *
     * @param receiver      接收器
     * @param configuration 配置
     */
    public MqttTransport(Receiver receiver, MqttConfiguration configuration) {
        this.receiver = receiver;
        this.configuration = configuration;
        this.shutdownHook = new Thread(() ->
                Optional.ofNullable(disposableServer).ifPresent(DisposableServer::dispose));
        Runtime.getRuntime().addShutdownHook(shutdownHook);
    }

    /**
     * 启动 MQTT 服务
     *
     * @param config 配置信息
     * @return MQTT 传输服务
     */
    public static Transport<MqttConfiguration> startMqtt(MqttConfiguration config) {
        return new MqttTransport(new MqttReceiver(), config);
    }

    /**
     * 启动 MQTTS 服务
     *
     * @param config 配置信息
     * @return MQTTS 传输服务
     */
    public static Transport<MqttConfiguration> startMqtts(MqttConfiguration config) {
        return new MqttTransport(new MqttsReceiver(), config);
    }

    /**
     * 启动 MQTT WS 服务
     *
     * @param config 配置信息
     * @return MQTT WS 传输服务
     */
    public static Transport<MqttConfiguration> startMqttWs(MqttConfiguration config) {
        return new MqttTransport(new MqttWsReceiver(), config);
    }

    /**
     * 启动 MQTT WSS 服务
     *
     * @param config 配置信息
     * @return MQTT WSS 传输服务
     */
    public static Transport<MqttConfiguration> startMqttWss(MqttConfiguration config) {
        return new MqttTransport(new MqttWssReceiver(), config);
    }

    /**
     * 启动传输
     *
     * @return 传输
     */
    @Override
    @SuppressWarnings("rawtypes")
    public Mono<Transport> start() {
        return Mono.deferContextual(view -> receiver.bind())
                .doOnNext(this::setDisposableServer)
                .thenReturn(this)
                .doOnSuccess(transport -> log.info("{} broker start success host {} port {}",
                        receiver.getName(),
                        disposableServer.host(),
                        disposableServer.port()))
                .cast(Transport.class)
                .contextWrite(context -> context.put(MqttReceiveContext.class, this.context(configuration)));
    }

    /**
     * 初始化服务上下文
     *
     * @param configuration 配置信息
     * @return 服务上下文
     */
    @Override
    @SuppressWarnings("unchecked")
    public ReceiveContext<MqttConfiguration> context(MqttConfiguration configuration) {
        synchronized (this) {
            String namespace = configuration.getClusterConfig().getNamespace();
            String node = configuration.getClusterConfig().getNode();
            ContextHolder holder = NamespaceContextHolder.get(namespace, node);
            if (holder.getContext() == null) {
                MqttReceiveContext context = new MqttReceiveContext(configuration, this);
                holder.setContext(context);
            }
            return (ReceiveContext<MqttConfiguration>) holder.getContext();
        }
    }

    /**
     * 释放传输资源
     */
    @Override
    public void dispose() {
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException | IllegalArgumentException ignored) {
            // JVM 正在关闭（hook 已由 JVM 接管）或 hook 已移除，重复 dispose 时安全忽略
        } catch (SecurityException e) {
            // 受限运行环境可能禁止操作 shutdown hook，继续释放 server
            log.warn("remove shutdown hook failed", e);
        }
        if (disposableServer != null) {
            this.disposableServer.dispose();
        }
    }

    /**
     * 是否已释放
     *
     * @return 是否已释放
     */
    @Override
    public boolean isDisposed() {
        if (disposableServer == null) {
            return false;
        }
        return this.disposableServer.isDisposed();
    }

    /**
     * 服务器释放配置
     *
     * @param disposableServer 服务器释放配置
     */
    private void setDisposableServer(DisposableServer disposableServer) {
        this.disposableServer = disposableServer;
    }

}
