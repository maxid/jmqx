package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectPayload;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.cluster.ClusterSession;
import plus.jmqx.broker.config.Configuration;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ContextHolder;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageDispatcher;
import plus.jmqx.broker.mqtt.message.MessageProcessor;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import plus.jmqx.broker.spi.DynamicLoader;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.netty.ReactorNetty;
import reactor.util.context.Context;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * MQTT 消息报文分发处理器
 *
 * @author maxid
 * @since 2025/4/15 09:35
 */
@Slf4j
public class MqttMessageDispatcher implements MessageDispatcher {

    private final Scheduler                                           publishScheduler;
    private final Scheduler                                           controlScheduler;
    private final Sinks.Many<MessageWrapper<MqttMessage>>             publishAcceptor;
    private final Sinks.Many<MessageWrapper<MqttMessage>>             controlAcceptor;
    private final Configuration                                       config;
    private final Map<MqttMessageType, MessageProcessor<MqttMessage>> processorMap;
    private final MessageProcessor<MqttMessage>                       defaultProcessor;
    private final MessageDispatcher                                   proxySelf;
    private final int                                                 publishThreads;
    private final int                                                 controlThreads;
    private final AtomicInteger                                       publishPending  = new AtomicInteger();
    private final AtomicInteger                                       publishActive   = new AtomicInteger();
    private final AtomicInteger                                       controlPending  = new AtomicInteger();
    private final AtomicInteger                                       controlActive   = new AtomicInteger();
    private final AtomicLong                                          publishOverflow = new AtomicLong();
    private final AtomicLong                                          controlOverflow = new AtomicLong();

    /**
     * 构建分发器并初始化处理管线
     *
     * @param config     配置
     * @param threadSize 线程数
     * @param queueSize  队列大小
     */
    @SuppressWarnings("unchecked")
    public MqttMessageDispatcher(Configuration config, Integer threadSize, Integer queueSize) {
        this.config = config;
        int publishThreads = Math.max(threadSize * 3 / 4, 1);
        int controlThreads = Math.max(threadSize - publishThreads, 2);
        this.publishThreads = publishThreads;
        this.controlThreads = controlThreads;
        // parallel：非阻塞 CPU 数据面/控制面（勿在此执行 Auth/ACL/Feign 等阻塞调用）
        this.publishScheduler = Schedulers.newParallel("jmqx-publish", publishThreads);
        this.controlScheduler = Schedulers.newParallel("jmqx-control", controlThreads);
        ContextHolder holder = NamespaceContextHolder.get(
                config.getClusterConfig().getNamespace(), config.getClusterConfig().getNode());
        holder.setPublishScheduler(this.publishScheduler);
        holder.setControlScheduler(this.controlScheduler);
        this.publishAcceptor = Sinks.many().multicast().onBackpressureBuffer(queueSize);
        this.controlAcceptor = Sinks.many().multicast().onBackpressureBuffer(queueSize);
        Stream<MessageProcessor<?>> processors = (Stream<MessageProcessor<?>>) (Stream<?>) DynamicLoader.findAll(MessageProcessor.class);
        Map<MqttMessageType, MessageProcessor<MqttMessage>> map = new EnumMap<>(MqttMessageType.class);
        MessageProcessor<MqttMessage>[] commonHolder = new MessageProcessor[1];
        processors.forEach(p -> {
            p.setNamespace(config.getClusterConfig().getNamespace());
            p.setNode(config.getClusterConfig().getNode());
            if (p.getMessageType() == MessageProcessor.CommonMessageType.class) {
                commonHolder[0] = (MessageProcessor<MqttMessage>) p;
            }
            for (MqttMessageType type : p.getMqttMessageTypes()) {
                MessageProcessor<MqttMessage> previous = map.put(type, (MessageProcessor<MqttMessage>) p);
                if (previous != null && previous != p) {
                    log.warn("duplicate processor mapping for {}: {} -> {}", type, previous.getClass().getName(), p.getClass().getName());
                }
            }
        });
        this.processorMap = map;
        this.defaultProcessor = commonHolder[0];
        this.proxySelf = MESSAGE_PROXY.proxy(this);

        startConsumer(publishAcceptor, publishScheduler, publishThreads);
        startConsumer(controlAcceptor, controlScheduler, controlThreads);
    }

    /**
     * 按消息类型投递到对应处理通道
     *
     * @param session 会话
     * @param wrapper 消息包装
     * @param context 上下文
     * @param <C>     配置类型
     */
    @Override
    public <C extends Configuration> void dispatch(MqttSession session, MessageWrapper<MqttMessage> wrapper, ReceiveContext<C> context) {
        MqttMessage message = wrapper.getMessage();
        MqttMessageType messageType = message.fixedHeader().messageType();
        initSession(session, message, messageType);
        wrapper.setGeneration(session.getGeneration());
        wrapper.setSession(session);
        if (messageType == MqttMessageType.PUBLISH) {
            emitAndRecord(this.publishAcceptor, wrapper, true);
        } else {
            emitAndRecord(this.controlAcceptor, wrapper, false);
        }
    }

    /**
     * 投递到对应 Sink 并上报队列/池指标
     *
     * @param sink    目标 Sink
     * @param wrapper 消息包装
     * @param publish 是否 PUBLISH 通道
     */
    private void emitAndRecord(Sinks.Many<MessageWrapper<MqttMessage>> sink,
                               MessageWrapper<MqttMessage> wrapper, boolean publish) {
        Sinks.EmitResult result = sink.tryEmitNext(wrapper);
        while (result == Sinks.EmitResult.FAIL_NON_SERIALIZED
                && RetryFailureHandler.RETRY_NON_SERIALIZED.onEmitFailure(SignalType.ON_NEXT, result)) {
            result = sink.tryEmitNext(wrapper);
        }
        AtomicInteger pending = publish ? publishPending : controlPending;
        AtomicInteger active = publish ? publishActive : controlActive;
        AtomicLong overflow = publish ? publishOverflow : controlOverflow;
        String pool = publish ? "jmqx-publish" : "jmqx-control";
        int threads = publish ? publishThreads : controlThreads;
        if (result == Sinks.EmitResult.OK) {
            int depth = pending.incrementAndGet();
            recordPoolSnapshot(pool, depth, active.get(), threads, overflow.get());
        } else {
            overflow.incrementAndGet();
        }
    }

    /**
     * 投递集群消息到本地分发器
     *
     * @param message 发布消息
     */
    @Override
    public void publish(MqttPublishMessage message) {
        publish(null, message);
    }

    /**
     * 向指定客户端设备下发消息
     * <p>
     * 设置 clientId 后走完整分发管线，借用 PublishProcessor 的 ACL 与订阅校验；
     * 目标未订阅主题时不下发。集群模式由 TailIntercept 自动扩散到各节点。
     *
     * @param clientId 目标设备 clientId
     * @param message  发布消息
     */
    @Override
    public void publish(String clientId, MqttPublishMessage message) {
        ReceiveContext<?> context = contextHolder().getContext();
        if (context == null) {
            MessageUtils.safeRelease(message);
            return;
        }
        MqttSession session = ClusterSession.DEFAULT_CLUSTER_SESSION;
        MessageWrapper<MqttMessage> wrapper = new MessageWrapper<>(message, System.currentTimeMillis(), Boolean.FALSE);
        if (clientId != null) {
            session = ClusterSession.wrapClientId(clientId);
            wrapper.setClientId(clientId);
        }
        // 走代理管线，确保 TailIntercept 执行集群扩散
        proxySelf.dispatch(session, wrapper, context);
    }

    /**
     * 初始化会话
     * <p>
     * 仅对 INIT 占位会话写入 clientId/username：CONNECT 分发在 event loop 上串行执行，
     * 首次 CONNECT 时占位会话必为 INIT；重复 CONNECT 不会改键污染 registry。
     * ConnectProcessor 随后会用解析后的 clientId 覆盖该值。
     *
     * @param session     会话
     * @param mqttMessage Mqtt 消息
     * @param messageType Mqtt 消息类型
     */
    private void initSession(MqttSession session, MqttMessage mqttMessage, MqttMessageType messageType) {
        if (MqttMessageType.CONNECT.equals(messageType)) {
            if (session.getStatus() == SessionStatus.INIT) {
                MqttConnectMessage message = (MqttConnectMessage) mqttMessage;
                MqttConnectPayload payload = message.payload();
                String clientId = payload.clientIdentifier();
                String username = payload.userName();
                session.setClientId(clientId);
                session.setUsername(username);
            } else {
                log.warn("ignore CONNECT payload for session in status {}", session.getStatus());
            }
        }
        if (MqttMessageType.CONNECT.equals(messageType) || MqttMessageType.DISCONNECT.equals(messageType)) {
            log.debug("【{}】{}", messageType, session);
        }
    }

    /**
     * 执行具体消息处理并释放资源
     *
     * @param wrapper 消息包装
     */
    private void processWrapper(MessageWrapper<MqttMessage> wrapper) {
        MqttMessage message = wrapper.getMessage();
        MqttMessageType messageType = message.fixedHeader().messageType();
        boolean publish = messageType == MqttMessageType.PUBLISH;
        AtomicInteger pending = publish ? publishPending : controlPending;
        AtomicInteger active = publish ? publishActive : controlActive;
        AtomicLong overflow = publish ? publishOverflow : controlOverflow;
        String pool = publish ? "jmqx-publish" : "jmqx-control";
        int threads = publish ? publishThreads : controlThreads;
        int activeCount = active.incrementAndGet();
        recordPoolSnapshot(pool, pending.get(), activeCount, threads, overflow.get());
        try {
            MqttSession wrapperSession = wrapper.getSession();
            MqttConnection source = wrapper.getConnection();
            if (wrapperSession != null
                    && (wrapperSession.getStatus() == SessionStatus.DESTROYED
                            || wrapper.getGeneration() != wrapperSession.getGeneration()
                            || (source != null && source.isSuperseded()))) {
                MetricsManagerHolder.get().recordDroppedMessage("stale_generation");
                log.debug("drop stale {} message for clientId={} (gen {} -> {}, status {})", messageType,
                        wrapperSession.getClientId(), wrapper.getGeneration(),
                        wrapperSession.getGeneration(), wrapperSession.getStatus());
                return;
            }
            MessageProcessor<MqttMessage> processor = processorMap.get(messageType);
            if (processor == null) {
                processor = defaultProcessor;
                if (processor == null) {
                    log.warn("no MessageProcessor for messageType {}", messageType);
                    return;
                }
            }
            ReceiveContext<?> context = contextHolder().getContext();
            if (context == null) {
                return;
            }
            try {
                processor.process(wrapper, wrapper.getSession(), Context.of(ReceiveContext.class, context));
            } catch (Exception e) {
                log.error("session {}, message: {}, error: {}", wrapper.getSession(), message, e.getMessage());
            }
        } finally {
            ReactorNetty.safeRelease(message.payload());
            int remainingActive = Math.max(0, active.decrementAndGet());
            int remaining = pending.updateAndGet(value -> Math.max(0, value - 1));
            recordPoolSnapshot(pool, remaining, remainingActive, threads, overflow.get());
        }
    }

    /**
     * 上报分发通道的队列深度与池状态
     *
     * @param pool     通道名称
     * @param pending  堆积消息数（含处理中）
     * @param active   活跃处理线程数
     * @param threads  配置线程数
     * @param overflow 累计溢出数
     */
    private void recordPoolSnapshot(String pool, int pending, int active, int threads, long overflow) {
        MetricsManagerHolder.get().recordQueueDepth(pool, pending);
        MetricsManagerHolder.get().recordPoolMetrics(pool, Math.max(0, pending - active),
                Math.min(active, threads), overflow, 0);
    }

    /**
     * 启动消费管线
     *
     * @param sink        消息接收器
     * @param scheduler   调度器
     * @param concurrency 并发度
     */
    private void startConsumer(Sinks.Many<MessageWrapper<MqttMessage>> sink, Scheduler scheduler, int concurrency) {
        int parallelism = Math.max(1, concurrency);
        sink.asFlux()
                .doOnError(e -> log.error("MqttMessageDispatcher consumer", e))
                .onErrorResume(e -> Mono.empty())
                .publishOn(scheduler)
                .flatMap(wrapper -> Mono.fromRunnable(() -> processWrapper(wrapper)), parallelism, parallelism)
                .subscribe();
    }

    /**
     * 失败重试处理器
     */
    public static class RetryFailureHandler implements Sinks.EmitFailureHandler {

        /**
         * 非串行化失败重试处理器单例
         */
        public static final RetryFailureHandler RETRY_NON_SERIALIZED = new RetryFailureHandler();

        /**
         * 创建失败重试处理器
         */
        public RetryFailureHandler() {
        }

        /**
         * 失败时短暂退避并重试
         *
         * @param signalType 信号类型
         * @param emitResult 发送结果
         * @return 是否继续重试
         */
        @Override
        public boolean onEmitFailure(@NonNull SignalType signalType, Sinks.@NonNull EmitResult emitResult) {
            if (emitResult == Sinks.EmitResult.FAIL_NON_SERIALIZED) {
                Thread.yield();
                return true;
            }
            if (emitResult == Sinks.EmitResult.FAIL_OVERFLOW) {
                log.warn("{} sink overflow, dropping message", signalType);
                MetricsManagerHolder.get().recordOverflow(signalType.name());
                return false;
            }
            return false;
        }
    }

    /**
     * 获取上下文持有器
     *
     * @return 上下文持有器
     */
    private ContextHolder contextHolder() {
        return NamespaceContextHolder.get(config.getClusterConfig().getNamespace(),
                config.getClusterConfig().getNode());
    }

}
