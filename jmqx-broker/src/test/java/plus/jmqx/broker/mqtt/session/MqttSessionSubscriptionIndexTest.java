package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class MqttSessionSubscriptionIndexTest {

    @Test
    void putReplacesByFilterAndRemoves() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        Subscription first = new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, 1);
        Subscription second = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, true, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE, 2);

        assertNull(session.putSubscription(first));
        assertSame(first, session.putSubscription(second));
        assertEquals(1, session.subscriptionCount());
        assertEquals(Set.of("a/b"), session.subscriptionFilters());
        assertSame(second, session.getSubscription("a/b"));

        assertSame(second, session.removeSubscription("a/b"));
        assertEquals(0, session.subscriptionCount());
    }

    @Test
    void subscriptionFiltersIsSnapshotAndClearRemovesAll() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.putSubscription(new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));

        Set<String> snapshot = session.subscriptionFilters();
        session.putSubscription(new Subscription("c/d", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null));

        assertEquals(Set.of("a/b"), snapshot);
        assertEquals(Set.of("a/b", "c/d"), session.subscriptionFilters());

        session.clearSubscriptions();
        assertEquals(0, session.subscriptionCount());
    }
}
