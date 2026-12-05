package plus.jmqx.broker.mqtt.topic;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriptionTest {

    @Test
    void storesOptionsAndIdentifier() {
        Subscription subscription = new Subscription("a/b", MqttQoS.AT_LEAST_ONCE, true, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS, 7);

        assertEquals("a/b", subscription.getTopicFilter());
        assertEquals(MqttQoS.AT_LEAST_ONCE, subscription.getGrantedQos());
        assertTrue(subscription.isNoLocal());
        assertTrue(subscription.isRetainAsPublished());
        assertEquals(MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS,
                subscription.getRetainHandling());
        assertEquals(7, subscription.getSubscriptionIdentifier());

        Subscription withoutFlags = new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        assertFalse(withoutFlags.isNoLocal());
        assertFalse(withoutFlags.isRetainAsPublished());
        assertNull(withoutFlags.getSubscriptionIdentifier());
    }

    @Test
    void withGrantedQosKeepsOtherOptions() {
        Subscription subscription = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, true, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE, 7);

        Subscription downgraded = subscription.withGrantedQos(MqttQoS.AT_LEAST_ONCE);

        assertNotSame(subscription, downgraded);
        assertEquals("a/b", downgraded.getTopicFilter());
        assertEquals(MqttQoS.AT_LEAST_ONCE, downgraded.getGrantedQos());
        assertTrue(downgraded.isNoLocal());
        assertFalse(downgraded.isRetainAsPublished());
        assertEquals(MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE,
                downgraded.getRetainHandling());
        assertEquals(Integer.valueOf(7), downgraded.getSubscriptionIdentifier());
    }

    @Test
    void equalityIsByTopicFilterOnly() {
        Subscription first = new Subscription("a/b", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        Subscription second = new Subscription("a/b", MqttQoS.EXACTLY_ONCE, true, true,
                MqttSubscriptionOption.RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE, 9);

        assertTrue(first.equals(first));
        assertFalse(first.equals(null));
        assertFalse(first.equals("a/b"));
        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());

        Subscription differentFilter = new Subscription("a/c", MqttQoS.AT_MOST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
        assertNotEquals(first, differentFilter);
    }
}
