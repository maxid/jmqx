package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.registry.impl.DefaultTopicRegistry;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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
}
