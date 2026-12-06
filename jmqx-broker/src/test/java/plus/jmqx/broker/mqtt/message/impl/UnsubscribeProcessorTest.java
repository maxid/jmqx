package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;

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
}
