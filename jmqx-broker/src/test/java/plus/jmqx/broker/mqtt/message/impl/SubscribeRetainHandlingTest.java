package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.topic.SubscribeTopic;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscribeRetainHandlingTest {

    @Test
    void retainHandlingZeroAlwaysSends() {
        assertTrue(SubscribeProcessor.shouldSendRetained(
                subscription(MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), true));
        assertTrue(SubscribeProcessor.shouldSendRetained(
                subscription(MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE), false));
    }

    @Test
    void retainHandlingOneSendsOnlyWhenNew() {
        Subscription subscription = subscription(
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS);
        assertTrue(SubscribeProcessor.shouldSendRetained(subscription, false));
        assertEquals(false, SubscribeProcessor.shouldSendRetained(subscription, true));
    }

    @Test
    void retainHandlingTwoNeverSends() {
        Subscription subscription = subscription(
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE);
        assertEquals(false, SubscribeProcessor.shouldSendRetained(subscription, false));
        assertEquals(false, SubscribeProcessor.shouldSendRetained(subscription, true));
    }

    @Test
    void planRetainedMergesQosAndIdentifiersPerTopic() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        registry.saveRetainMessage(RetainMessage.builder()
                .topic("a/b").qos(1).body(new byte[]{1}).retain(true).userProperties("{}").build());
        MqttSession session = MqttConnection.init(null, null).currentSession();
        List<SubscribeProcessor.GrantedSubscription> granted = List.of(
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/#", MqttQoS.AT_MOST_ONCE, session),
                        new Subscription("a/#", MqttQoS.AT_MOST_ONCE, false, false,
                                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 1), true),
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.AT_LEAST_ONCE, session),
                        new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 2), true));

        List<SubscribeProcessor.RetainedDelivery> deliveries = SubscribeProcessor.planRetained(
                registry, granted, Set.of("a/#", "a/b"));

        assertEquals(1, deliveries.size());
        assertEquals("a/b", deliveries.get(0).topic());
        assertEquals(MqttQoS.AT_LEAST_ONCE, deliveries.get(0).qos());
        assertEquals(Set.of(1, 2), deliveries.get(0).identifiers());
    }

    @Test
    void planRetainedSkipsExistingFilterForRetainHandlingOne() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        registry.saveRetainMessage(RetainMessage.builder()
                .topic("a/b").qos(1).body(new byte[]{1}).retain(true).userProperties("{}").build());
        MqttSession session = MqttConnection.init(null, null).currentSession();
        List<SubscribeProcessor.GrantedSubscription> granted = List.of(
                new SubscribeProcessor.GrantedSubscription(
                        new SubscribeTopic("a/b", MqttQoS.AT_LEAST_ONCE, session),
                        new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, false, false,
                                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS, null),
                        false));

        assertTrue(SubscribeProcessor.planRetained(registry, granted, Set.of()).isEmpty());
    }

    private static Subscription subscription(MqttSubscriptionOption.RetainedHandlingPolicy policy) {
        return new Subscription("a/#", MqttQoS.AT_LEAST_ONCE, false, false, policy, 3);
    }
}
