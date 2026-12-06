package plus.jmqx.broker.mqtt.message;

import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 按会话合并重叠订阅并生成投递计划
 *
 * @author maxid
 * @since 2026/12/5
 */
@Slf4j
public final class SubscriptionDelivery {

    private SubscriptionDelivery() {
    }

    /**
     * 单个会话的投递计划
     *
     * @param session         目标会话
     * @param qos             合并后的下发 QoS
     * @param retain          下发 retain 标志
     * @param packetId        报文标识；离线会话为 0，由调用方入队时分配
     * @param extraProperties 仅包含 broker 追加的订阅标识属性；可能为
     *                        {@link MqttProperties#NO_PROPERTIES}。源消息属性由
     *                        {@code MessageUtils.wrapPublishMessage} 单独复制，避免重复
     * @param identifiers     合并后的订阅标识集合（不可修改）
     */
    public record Delivery(MqttSession session, MqttQoS qos, boolean retain,
                           int packetId, MqttProperties extraProperties, Set<Integer> identifiers) {
    }

    /**
     * 按会话合并重叠订阅并生成投递计划
     * <p>
     * 仅合并同会话内仍存在于订阅索引中的 filter：索引缺失的匹配项被忽略；
     * No Local 命中发布者时该 filter 不参与合并；已销毁会话直接跳过。
     * 本方法不发送消息、不管理消息引用；离线会话不生成报文标识，由调用方以 packetId=0 入队。
     *
     * @param matches           主题匹配得到的订阅集合
     * @param publisherClientId 发布者 clientId，可空
     * @param publishQos        发布 QoS
     * @param publishRetain     发布 retain 标志
     * @return 每个会话至多一条投递计划
     */
    public static List<Delivery> plan(Set<SubscribeTopic> matches,
                                      String publisherClientId,
                                      MqttQoS publishQos,
                                      boolean publishRetain) {
        Objects.requireNonNull(matches, "matches");
        Objects.requireNonNull(publishQos, "publishQos");
        Map<MqttSession, List<SubscribeTopic>> grouped = new LinkedHashMap<>();
        for (SubscribeTopic match : matches) {
            grouped.computeIfAbsent(match.getSession(), s -> new ArrayList<>()).add(match);
        }
        List<Delivery> deliveries = new ArrayList<>(grouped.size());
        for (Map.Entry<MqttSession, List<SubscribeTopic>> entry : grouped.entrySet()) {
            MqttSession session = entry.getKey();
            if (session.getStatus() == SessionStatus.DESTROYED) {
                continue;
            }
            int maxGranted = -1;
            boolean anyRap = false;
            Set<Integer> identifiers = new LinkedHashSet<>();
            for (SubscribeTopic match : entry.getValue()) {
                Subscription subscription = session.getSubscription(match.getTopicFilter());
                if (subscription == null) {
                    continue;
                }
                if (subscription.isNoLocal() && publisherClientId != null
                        && publisherClientId.equals(session.getClientId())) {
                    continue;
                }
                maxGranted = Math.max(maxGranted, subscription.getGrantedQos().value());
                anyRap |= subscription.isRetainAsPublished();
                if (subscription.getSubscriptionIdentifier() != null) {
                    identifiers.add(subscription.getSubscriptionIdentifier());
                }
            }
            if (maxGranted < 0) {
                continue;
            }
            MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(publishQos.value(), maxGranted));
            int packetId = 0;
            // 离线会话由调用方以 packetId=0 入队；只有在线投递才需要占用报文标识
            if (deliveryQos.value() > 0 && session.getStatus() == SessionStatus.ONLINE) {
                packetId = session.generateMessageId();
                if (packetId < 0) {
                    log.warn("skip delivery to [{}]: no available packet ID", session.getClientId());
                    MetricsManagerHolder.get().recordDroppedMessage("packet_id_exhausted");
                    continue;
                }
            }
            boolean retain = anyRap && publishRetain;
            Set<Integer> deliveryIdentifiers =
                    Collections.unmodifiableSet(new LinkedHashSet<>(identifiers));
            MqttProperties extraProperties = subscriptionIdentifiers(session, identifiers);
            deliveries.add(new Delivery(session, deliveryQos, retain, packetId,
                    extraProperties, deliveryIdentifiers));
        }
        return deliveries;
    }

    /**
     * 为单个订阅生成投递计划（共享订阅使用）。
     *
     * <p>仅接受 ONLINE 会话；No Local 已由共享订阅校验禁止，本方法不重复检查。</p>
     *
     * @param session       目标会话
     * @param subscription  会话索引中的订阅
     * @param publishQos    发布 QoS
     * @param publishRetain 发布 retain 标志
     * @return 投递计划；会话离线或报文标识耗尽时返回 {@code null}
     */
    public static Delivery planForSubscription(MqttSession session, Subscription subscription,
                                               MqttQoS publishQos, boolean publishRetain) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(subscription, "subscription");
        Objects.requireNonNull(publishQos, "publishQos");
        if (session.getStatus() != SessionStatus.ONLINE) {
            return null;
        }
        MqttQoS deliveryQos = MqttQoS.valueOf(Math.min(publishQos.value(),
                subscription.getGrantedQos().value()));
        int packetId = 0;
        if (deliveryQos.value() > 0) {
            packetId = session.generateMessageId();
            if (packetId < 0) {
                log.warn("skip shared delivery to [{}]: no available packet ID",
                        session.getClientId());
                MetricsManagerHolder.get().recordDroppedMessage("packet_id_exhausted");
                return null;
            }
        }
        Integer identifier = subscription.getSubscriptionIdentifier();
        Set<Integer> identifiers = identifier == null
                ? Collections.emptySet() : Collections.singleton(identifier);
        Set<Integer> immutableIdentifiers =
                Collections.unmodifiableSet(new LinkedHashSet<>(identifiers));
        MqttProperties extraProperties = subscriptionIdentifiers(session, immutableIdentifiers);
        boolean retain = subscription.isRetainAsPublished() && publishRetain;
        return new Delivery(session, deliveryQos, retain, packetId, extraProperties,
                immutableIdentifiers);
    }

    /**
     * 构造 Subscription Identifier 属性（仅 MQTT 5 且非空时写入）
     *
     * @param session     会话
     * @param identifiers 订阅标识集合
     * @return MQTT 属性；v3 或空集合时返回 {@link MqttProperties#NO_PROPERTIES}
     */
    public static MqttProperties subscriptionIdentifiers(MqttSession session, Set<Integer> identifiers) {
        if (session.getProtocolVersion() != MqttVersion.MQTT_5.protocolLevel() || identifiers.isEmpty()) {
            return MqttProperties.NO_PROPERTIES;
        }
        MqttProperties properties = new MqttProperties();
        for (Integer identifier : identifiers) {
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), identifier));
        }
        return properties;
    }
}
