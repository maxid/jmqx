package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttMessageIdAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.acl.AclAction;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.cluster.ClusterMessage;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.config.Configuration;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import plus.jmqx.broker.mqtt.message.ReasonProperties;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.message.SubscribeTopicMessage;
import plus.jmqx.broker.mqtt.message.SubscriptionDelivery;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry.SharedKey;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.topic.SharedTopicFilter;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;
import plus.jmqx.broker.concurrent.SchedulerTasks;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_UNSPECIFIED_ERROR;

/**
 * SUBSCRIBE 消息流程处理
 *
 * @author maxid
 * @since 2025/4/9 16:31
 */
@Slf4j
public class SubscribeProcessor extends NamespceMessageProcessor<MqttSubscribeMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    private static final int MAX_SUBSCRIPTION_IDENTIFIER = 268_435_455;

    static {
        MESSAGE_TYPES.add(MqttMessageType.SUBSCRIBE);
    }

    /**
     * 返回处理的消息类型列表
     *
     * @return 消息类型列表
     */
    @Override
    public List<MqttMessageType> getMqttMessageTypes() {
        return MESSAGE_TYPES;
    }

    /**
     * 返回订阅消息类型包装
     *
     * @return 订阅消息类型包装类
     */
    @Override
    public Class<SubscribeMessageType> getMessageType() {
        return SubscribeMessageType.class;
    }

    /**
     * 处理订阅消息并注册订阅关系
     *
     * @param wrapper 消息包装
     * @param session 会话
     * @param view    上下文视图
     */
    @Override
    public void process(MessageWrapper<MqttSubscribeMessage> wrapper, MqttSession session, ContextView view) {
        MqttSubscribeMessage message = wrapper.getMessage();
        MetricsManagerHolder.get().incrementSubscribeEvents();
        ReceiveContext<?> context = view.get(ReceiveContext.class);
        TopicRegistry topicRegistry = context.getTopicRegistry();
        MessageRegistry messageRegistry = context.getMessageRegistry();
        AclManager aclManager = context.getAclManager();
        int denyReasonCode = session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()
                ? CONNECTION_REFUSED_NOT_AUTHORIZED_5.byteValue() : CONNECTION_REFUSED_UNSPECIFIED_ERROR.byteValue();
        final int subscriptionLimit;
        if (context.getConfiguration() instanceof MqttConfiguration mqttCfg
                && mqttCfg.getMaxTopicSubscriptions() != null && mqttCfg.getMaxTopicSubscriptions() > 0) {
            subscriptionLimit = mqttCfg.getMaxTopicSubscriptions();
        } else {
            subscriptionLimit = 0;
        }
        // 提前拷贝订阅列表，避免异步 ACL 完成后依赖可能已释放的报文对象
        List<MqttTopicSubscription> subscriptions = new ArrayList<>(message.payload().topicSubscriptions());
        int messageId = message.variableHeader().messageId();
        int existingTopicCount = session.subscriptionCount();

        byte mqttVersion = session.getProtocolVersion();
        ParsedIdentifier identifier = parseSubscriptionIdentifier(message, mqttVersion);
        if (!identifier.valid()) {
            MetricsManagerHolder.get().recordDroppedMessage("subscription_identifier_invalid");
            MqttConnection source = session.getMqttConnection();
            if (source != null) {
                byte reasonCode = MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue();
                MqttProperties diagnostics = ReasonProperties.buildAlways(
                        session.getProtocolVersion(), reasonCode & 0xFF, context.getConfiguration());
                source.closeWithDisconnect(reasonCode, diagnostics);
            }
            log.warn("invalid SUBSCRIBE subscription identifier from [{}], messageId={}",
                    session.getClientId(), messageId);
            return;
        }
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                && hasSharedNoLocal(subscriptions)) {
            MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
            MqttConnection source = session.getMqttConnection();
            if (source != null) {
                byte reasonCode = MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue();
                MqttProperties diagnostics = ReasonProperties.buildAlways(
                        session.getProtocolVersion(), reasonCode & 0xFF,
                        context.getConfiguration());
                source.closeWithDisconnect(reasonCode, diagnostics);
            }
            log.warn("shared subscription with No Local from [{}], messageId={}",
                    session.getClientId(), messageId);
            return;
        }
        Set<String> existingFilters = session.subscriptionFilters();

        MqttConnection connection = session.getMqttConnection();
        int maximumQos = connection != null
                ? connection.getMaximumQos() : ServerCapabilities.defaults().maximumQos();
        // 使用 dispatcher 入队时快照并被其校验过的 generation，避免重新读取时放宽窗口
        long expectedGeneration = wrapper.getGeneration();

        context.getAclExecutor().supply(
                () -> evaluateSubscriptions(aclManager, session, subscriptions, subscriptionLimit,
                        existingTopicCount, existingFilters, denyReasonCode, maximumQos, identifier.value()),
                emptyResult(subscriptions.size(), denyReasonCode),
                session.getClientId()
        ).whenComplete((result, ex) -> {
            Runnable apply = () -> {
                SubscribeAclResult aclResult = result == null
                        ? emptyResult(subscriptions.size(), denyReasonCode) : result;
                applySubscribeResult(context, session, topicRegistry, messageRegistry, messageId,
                        expectedGeneration, aclResult);
            };
            // 非阻塞 ACL：supply 已在当前（control）线程完成，直接应用，避免再 schedule 一次
            if (!context.getAclExecutor().requiresOffload()) {
                apply.run();
            } else {
                scheduleOnControl(apply);
            }
        });
    }

    SubscribeAclResult evaluateSubscriptions(AclManager aclManager,
                                             MqttSession session,
                                             List<MqttTopicSubscription> subscriptions,
                                             int subscriptionLimit,
                                             int existingTopicCount,
                                             Set<String> existingFilters,
                                             int denyReasonCode,
                                             int maximumQos,
                                             Integer subscriptionIdentifier) {
        List<GrantedSubscription> grantedSubscriptions = new ArrayList<>();
        List<Integer> reasonCodes = new ArrayList<>(subscriptions.size());
        Set<String> admittedThisPacket = new HashSet<>();
        int addedCount = 0;
        boolean mqtt5 = session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel();
        for (MqttTopicSubscription subscription : subscriptions) {
            String filter = subscription.topicFilter();
            SharedTopicFilter.Status sharedStatus = SharedTopicFilter.status(filter);
            if (sharedStatus == SharedTopicFilter.Status.INVALID) {
                MetricsManagerHolder.get().recordDroppedMessage("shared_subscription_invalid");
                // v5 使用 Topic Filter Invalid；v3 无 0x8F，回退为既有拒绝码 0x80
                reasonCodes.add(mqtt5
                        ? (MqttReasonCodes.SubAck.TOPIC_FILTER_INVALID.byteValue() & 0xFF)
                        : (denyReasonCode & 0xFF));
                continue;
            }
            SharedTopicFilter.Parsed shared = sharedStatus == SharedTopicFilter.Status.SHARED
                    ? SharedTopicFilter.parse(filter) : null;
            // 同一报文内重复 filter 只按一次计入配额，但仍需处理后续替换
            boolean newForQuota = !existingFilters.contains(filter) && !admittedThisPacket.contains(filter);
            if (newForQuota && subscriptionLimit > 0 && existingTopicCount + addedCount >= subscriptionLimit) {
                log.warn("max subscriptions ({}) reached for [{}]", subscriptionLimit, session.getClientId());
                reasonCodes.add(denyReasonCode);
                continue;
            }
            int granted = grantedQos(subscription.qualityOfService().value(), maximumQos);
            SubscribeTopic topic = new SubscribeTopic(filter, MqttQoS.valueOf(granted), session);
            String aclFilter = shared == null ? filter : shared.baseFilter();
            if (aclManager.check(session, aclFilter, AclAction.SUBSCRIBE)) {
                // v3 不解析订阅选项，强制使用协议默认值，避免继承 option 中的 v5 位
                MqttSubscriptionOption option = mqtt5
                        ? subscription.option()
                        : MqttSubscriptionOption.onlyFromQos(MqttQoS.valueOf(granted));
                Subscription entry = new Subscription(filter, MqttQoS.valueOf(granted),
                        option.isNoLocal(), option.isRetainAsPublished(), option.retainHandling(),
                        subscriptionIdentifier);
                grantedSubscriptions.add(new GrantedSubscription(topic, entry, newForQuota, shared));
                if (newForQuota) {
                    addedCount++;
                    admittedThisPacket.add(filter);
                }
                reasonCodes.add(granted);
            } else {
                reasonCodes.add(denyReasonCode);
            }
        }
        return new SubscribeAclResult(grantedSubscriptions, reasonCodes);
    }

    /**
     * 判断 SUBSCRIBE 是否包含 No Local=1 的共享订阅。
     *
     * @param subscriptions 订阅列表
     * @return 是否包含
     */
    static boolean hasSharedNoLocal(List<MqttTopicSubscription> subscriptions) {
        for (MqttTopicSubscription subscription : subscriptions) {
            if (SharedTopicFilter.isShared(subscription.topicFilter())
                    && subscription.option().isNoLocal()) {
                return true;
            }
        }
        return false;
    }

    private void applySubscribeResult(ReceiveContext<?> context,
                                      MqttSession session,
                                      TopicRegistry topicRegistry,
                                      MessageRegistry messageRegistry,
                                      int messageId,
                                      long expectedGeneration,
                                      SubscribeAclResult result) {
        // 异步 ACL 完成时会话可能已被接管/销毁，late apply 不得重新填充索引或注册表
        if (!canApplySubscribe(session, expectedGeneration)) {
            return;
        }
        SharedSubscriptionRegistry sharedRegistry = context.getSharedSubscriptionRegistry();
        List<GrantedSubscription> granted = result.granted();
        Map<String, Subscription> previous = new HashMap<>();
        Set<String> newFilters = new HashSet<>();
        if (!granted.isEmpty()) {
            for (GrantedSubscription entry : granted) {
                String filter = entry.topic().getTopicFilter();
                // 替换判断以应用时的会话索引为准：同一报文内重复 filter 的后者覆盖前者
                boolean existed = session.getSubscription(filter) != null;
                // 索引先写、registry 后写：保证 registry 永远是索引的子集。
                // 重订阅直接覆盖 registry 而不先移除旧项，避免出现并发 PUBLISH 漏投的可见空窗。
                // 注意：SubscribeTopic.equals 仅比较 filter+session，Set.add 对已存在项不会替换，
                // 因此 registry 中该 filter 的 QoS 可能保留旧值。这是可接受的：投递以会话索引
                // 授予的 QoS 为准（见 SubscriptionDelivery.plan），registry 的 QoS 只参与主题匹配。
                // 同一报文内重复 filter 时 registry 的 QoS 可能是第一项的值，而会话索引与最终
                // 下发 QoS 取最后一项，属预期行为。
                Subscription old = session.putSubscription(entry.subscription());
                if (!previous.containsKey(filter)) {
                    previous.put(filter, old);
                }
                if (entry.shared() == null) {
                    topicRegistry.registrySubscribeTopic(entry.topic());
                } else {
                    sharedRegistry.register(new SharedKey(
                            entry.shared().shareName(), entry.shared().baseFilter()), session);
                }
                if (!existed) {
                    newFilters.add(filter);
                }
            }
            // 注册表写入后再次校验；失败则补偿回滚，避免已销毁会话的 registry 项泄漏
            if (!canApplySubscribe(session, expectedGeneration)) {
                rollbackSubscribe(session, topicRegistry, sharedRegistry, granted, previous);
                return;
            }
            for (String filter : newFilters) {
                clusterSubscribe(context, filter);
            }
            List<GrantedSubscription> retainedGranted = granted.stream()
                    .filter(entry -> entry.shared() == null)
                    .toList();
            List<RetainedDelivery> retained = planRetained(
                    messageRegistry, retainedGranted, newFilters);
            for (RetainedDelivery delivery : retained) {
                MqttProperties extras = SubscriptionDelivery.subscriptionIdentifiers(
                        session, delivery.identifiers());
                MqttPublishMessage publish = delivery.message().toPublishMessage(
                        session, delivery.qos().value(), extras);
                if (publish == null) {
                    MetricsManagerHolder.get().recordDroppedMessage(delivery.message()
                            .isExpired(System.currentTimeMillis()) ? "message_expired" : "packet_id_exhausted");
                    continue;
                }
                session.write(publish, delivery.qos().value() > 0);
            }
        }
        session.write(buildSubAckMessage(session, messageId, result.reasonCodes(),
                context.getConfiguration()), false);
    }

    /**
     * 构造 SUBACK 报文。
     * <p>
     * v5 且存在拒绝原因码时附带诊断属性，并受客户端 Request Problem Information 抑制；
     * 全部成功或非 v5 时保持无属性旧形态。
     *
     * @param session     会话
     * @param messageId   报文标识
     * @param reasonCodes 与请求顺序一致的 reason code
     * @param config      配置
     * @return SUBACK 报文
     */
    static MqttSubAckMessage buildSubAckMessage(MqttSession session, int messageId,
                                                List<Integer> reasonCodes, Configuration config) {
        Integer rejection = null;
        for (Integer code : reasonCodes) {
            // 拒绝码可能以 Netty byteValue() 的负 int 形式存在，统一按无符号字节判断
            if (code != null && (code & 0xFF) >= 0x80) {
                rejection = code;
                break;
            }
        }
        if (rejection == null) {
            return MqttMessageBuilder.subAckMessage(messageId, reasonCodes);
        }
        MqttProperties diagnostics = ReasonProperties.build(session.getMqttConnection(),
                session.getProtocolVersion(), rejection & 0xFF, config);
        if (session.getProtocolVersion() == MqttVersion.MQTT_5.protocolLevel()
                && diagnostics != MqttProperties.NO_PROPERTIES) {
            return MqttMessageBuilder.subAckMessage(messageId, reasonCodes, diagnostics);
        }
        return MqttMessageBuilder.subAckMessage(messageId, reasonCodes);
    }

    /**
     * 判断异步订阅结果是否仍可应用到当前会话
     *
     * @param session            会话
     * @param expectedGeneration 发起订阅时的会话 generation
     * @return 会话未销毁且 generation 未变化时返回 true
     */
    static boolean canApplySubscribe(MqttSession session, long expectedGeneration) {
        return session.getStatus() != SessionStatus.DESTROYED
                && session.getGeneration() == expectedGeneration;
    }

    /**
     * 兼容旧测试的普通订阅回滚入口。
     *
     * @param session       会话
     * @param topicRegistry 主题注册中心
     * @param granted       本次授予
     * @param previous      旧订阅
     */
    static void rollbackSubscribe(MqttSession session, TopicRegistry topicRegistry,
                                  List<GrantedSubscription> granted,
                                  Map<String, Subscription> previous) {
        for (GrantedSubscription entry : granted) {
            if (entry.shared() != null) {
                throw new IllegalArgumentException("shared rollback requires shared registry");
            }
        }
        rollbackSubscribe(session, topicRegistry, new DefaultSharedSubscriptionRegistry(),
                granted, previous);
    }

    /**
     * 订阅应用失败时补偿回滚会话索引、普通 registry 与共享注册表。
     *
     * @param session        会话
     * @param topicRegistry  主题注册中心
     * @param sharedRegistry 共享订阅注册表
     * @param granted        本次授予
     * @param previous       各 filter 在本次写入前的旧订阅
     */
    static void rollbackSubscribe(MqttSession session, TopicRegistry topicRegistry,
                                  SharedSubscriptionRegistry sharedRegistry,
                                  List<GrantedSubscription> granted,
                                  Map<String, Subscription> previous) {
        boolean destroyed = session.getStatus() == SessionStatus.DESTROYED;
        for (GrantedSubscription entry : granted) {
            String filter = entry.topic().getTopicFilter();
            // 该 entry 已被更新的 apply 或接管连接改写时，旧 apply 的回滚必须放弃，
            // 否则会用更旧的订阅覆盖新状态。
            Subscription current = session.getSubscription(filter);
            if (current != entry.subscription()) {
                continue;
            }
            Subscription old = previous.get(filter);
            if (!destroyed && old != null) {
                if (entry.shared() == null) {
                    topicRegistry.removeSubscribeTopic(entry.topic());
                    topicRegistry.registrySubscribeTopic(
                            new SubscribeTopic(filter, old.getGrantedQos(), session));
                } else {
                    SharedKey key = new SharedKey(
                            entry.shared().shareName(), entry.shared().baseFilter());
                    session.putSubscription(old);
                    sharedRegistry.register(key, session);
                    continue;
                }
                session.putSubscription(old);
                continue;
            }
            if (entry.shared() == null) {
                topicRegistry.removeSubscribeTopic(entry.topic());
            } else {
                sharedRegistry.unregister(new SharedKey(
                        entry.shared().shareName(), entry.shared().baseFilter()), session);
            }
            session.removeSubscription(filter);
        }
    }

    private static SubscribeAclResult emptyResult(int size, int denyReasonCode) {
        List<Integer> reasonCodes = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            reasonCodes.add(denyReasonCode);
        }
        return new SubscribeAclResult(List.of(), reasonCodes);
    }

    private void clusterSubscribe(ReceiveContext<?> context, String topicFilter) {
        ClusterRegistry registry = context.getClusterRegistry();
        if (registry == null) {
            return;
        }
        MqttConfiguration.ClusterConfig config = context.getConfiguration().getClusterConfig();
        if (config == null || !config.isEnabled()) {
            return;
        }
        SubscribeTopicMessage stm = new SubscribeTopicMessage(config.getClusterId(), topicFilter, true);
        SchedulerTasks.subscribeOnCluster(contextHolder(),
                        registry.spreadPublishMessage(new ClusterMessage(stm, ClusterMessage.ClusterEvent.SUBSCRIBE)))
                .subscribe();
    }

    /**
     * 根据 Retain Handling 判断是否下发保留消息
     *
     * @param subscription  订阅
     * @param existedBefore 应用订阅前会话中是否已存在该 filter
     * @return 是否下发
     */
    static boolean shouldSendRetained(Subscription subscription, boolean existedBefore) {
        return switch (subscription.getRetainHandling()) {
            case SEND_AT_SUBSCRIBE -> true;
            case SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS -> !existedBefore;
            case DONT_SEND_AT_SUBSCRIBE -> false;
        };
    }

    /**
     * 合并后的保留消息投递计划。
     *
     * @param topic       保留消息的实际主题
     * @param qos         授予 QoS 与保留消息 QoS 的较小值
     * @param identifiers 命中的订阅标识集合
     * @param message     保留消息
     */
    record RetainedDelivery(String topic, MqttQoS qos, Set<Integer> identifiers, RetainMessage message) {
    }

    /**
     * 生成保留消息投递计划：按实际主题去重，合并最大授予 QoS 与订阅标识。
     * <p>
     * Retain Handling 只决定某条保留消息是否被本次订阅触发，不决定匹配的订阅是否参与
     * QoS 与订阅标识合并：同一实际主题可被多个 filter 匹配，即使某个 filter 因 RH 被跳过，
     * 其授予 QoS 与订阅标识仍需计入最终投递。同一 filter 多次出现时以最后一次为准，
     * 与会话索引/重复 filter 替换语义一致。
     *
     * @param messageRegistry 消息注册中心
     * @param granted         本次授予的订阅
     * @param newFilters      应用阶段实际新增的 filter，用于 Retain Handling=1 判定
     * @return 去重后的投递计划
     */
    static List<RetainedDelivery> planRetained(MessageRegistry messageRegistry,
                                               List<GrantedSubscription> granted,
                                               Set<String> newFilters) {
        // 同一 filter 只保留最后一次授予结果（last wins）
        Map<String, GrantedSubscription> effective = new LinkedHashMap<>();
        for (GrantedSubscription entry : granted) {
            effective.put(entry.topic().getTopicFilter(), entry);
        }
        Map<String, Integer> maxGranted = new LinkedHashMap<>();
        Map<String, Set<Integer>> identifiers = new LinkedHashMap<>();
        Map<String, RetainMessage> messages = new LinkedHashMap<>();
        Set<String> sendTopics = new LinkedHashSet<>();
        for (GrantedSubscription entry : effective.values()) {
            String filter = entry.topic().getTopicFilter();
            boolean send = shouldSendRetained(entry.subscription(), !newFilters.contains(filter));
            for (RetainMessage message : messageRegistry.getRetainMessage(filter)) {
                String topic = message.getTopic();
                // 无论 RH 是否触发，匹配订阅都参与 QoS 与标识合并
                maxGranted.merge(topic, entry.subscription().getGrantedQos().value(), Math::max);
                messages.put(topic, message);
                Integer identifier = entry.subscription().getSubscriptionIdentifier();
                if (identifier != null) {
                    identifiers.computeIfAbsent(topic, t -> new LinkedHashSet<>()).add(identifier);
                }
                if (send) {
                    sendTopics.add(topic);
                }
            }
        }
        List<RetainedDelivery> deliveries = new ArrayList<>(sendTopics.size());
        for (String topic : sendTopics) {
            RetainMessage message = messages.get(topic);
            int qos = Math.min(maxGranted.get(topic), message.getQos());
            deliveries.add(new RetainedDelivery(topic, MqttQoS.valueOf(qos),
                    identifiers.getOrDefault(topic, Set.of()), message));
        }
        return deliveries;
    }

    /**
     * SUBSCRIBE 包级 Subscription Identifier 解析结果。
     *
     * @param value 合法的订阅标识；未设置或非法时为 null
     * @param valid 是否合法；false 时调用方应以协议错误断开连接
     */
    record ParsedIdentifier(Integer value, boolean valid) {
    }

    /**
     * 解析 SUBSCRIBE 报文中的 Subscription Identifier。
     * <p>
     * 仅 MQTT 5 支持该属性：至多出现一次，取值范围 1..268435455；
     * v3 或属性缺省时返回合法且 value 为 null。
     *
     * @param message     SUBSCRIBE 报文
     * @param mqttVersion 会话协议版本
     * @return 解析结果
     */
    static ParsedIdentifier parseSubscriptionIdentifier(MqttSubscribeMessage message, byte mqttVersion) {
        if (mqttVersion != MqttVersion.MQTT_5.protocolLevel()
                || !(message.variableHeader() instanceof MqttMessageIdAndPropertiesVariableHeader header)
                || header.properties() == null) {
            return new ParsedIdentifier(null, true);
        }
        // Netty 4.1.119 的 getProperties 返回原始 MqttProperty，无法参数化为 MqttProperty<?>
        List<? extends MqttProperties.MqttProperty> identifiers = header.properties()
                .getProperties(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value());
        if (identifiers.size() > 1) {
            return new ParsedIdentifier(null, false);
        }
        if (identifiers.isEmpty()) {
            return new ParsedIdentifier(null, true);
        }
        int value = ((MqttProperties.IntegerProperty) identifiers.get(0)).value();
        return value >= 1 && value <= MAX_SUBSCRIPTION_IDENTIFIER
                ? new ParsedIdentifier(value, true) : new ParsedIdentifier(null, false);
    }

    /**
     * 评估阶段生成的授予订阅。
     *
     * @param topic       主题与授予 QoS
     * @param subscription 待写入会话索引的订阅
     * @param newForQuota 评估期配额提示：为本报文内首次出现且报文前不存在的 filter；
     *                    仅用于配额计数，不代表应用时会话中仍不存在该 filter
     * @param shared      共享订阅解析结果；普通订阅为 null
     */
    record GrantedSubscription(SubscribeTopic topic, Subscription subscription,
                               boolean newForQuota, SharedTopicFilter.Parsed shared) {
        GrantedSubscription(SubscribeTopic topic, Subscription subscription, boolean newForQuota) {
            this(topic, subscription, newForQuota, null);
        }
    }

    /**
     * SUBSCRIBE 评估结果。
     *
     * @param granted     通过 ACL 的订阅
     * @param reasonCodes 与请求顺序一致的 SUBACK reason code
     */
    record SubscribeAclResult(List<GrantedSubscription> granted, List<Integer> reasonCodes) {
    }

    /**
     * 计算 SUBACK 授予 QoS
     *
     * @param requested  请求 QoS
     * @param maximumQos 服务端上限
     * @return 授予 QoS
     */
    static int grantedQos(int requested, int maximumQos) {
        return Math.min(requested, maximumQos);
    }

}
