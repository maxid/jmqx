package plus.jmqx.broker.mqtt.registry;

import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.channel.SessionStatus;
import plus.jmqx.broker.mqtt.registry.impl.DefaultSharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultSharedSubscriptionRegistryTest {

    @Test
    void matchesExactAndWildcardGroups() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        MqttSession session = session("c1", "$share/g/sensor/+");
        registry.register(key("g", "sensor/+"), session);

        assertEquals(List.of(key("g", "sensor/+")), registry.match("sensor/1"));
        assertTrue(registry.match("sensor").isEmpty());
        assertTrue(registry.match("sensor/1/2").isEmpty());

        registry.register(key("h", "#"), session("c2", "$share/h/#"));
        assertEquals(2, registry.match("sensor/1").size());
    }

    @Test
    void roundRobinsMembersAndSkipsOffline() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        MqttSession first = session("c1", "$share/g/t");
        MqttSession second = session("c2", "$share/g/t");
        registry.register(key("g", "t"), first);
        registry.register(key("g", "t"), second);

        assertSame(first, registry.select(key("g", "t")).session());
        assertSame(second, registry.select(key("g", "t")).session());
        assertSame(first, registry.select(key("g", "t")).session());

        first.setStatus(SessionStatus.OFFLINE);
        assertSame(second, registry.select(key("g", "t")).session());
        assertSame(second, registry.select(key("g", "t")).session());
        assertTrue(registry.hasOnlineMember(key("g", "t")));
    }

    @Test
    void duplicateRegistrationDoesNotDuplicateMember() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        MqttSession session = session("c1", "$share/g/t");
        registry.register(key("g", "t"), session);
        registry.register(key("g", "t"), session);

        assertSame(session, registry.select(key("g", "t")).session());
        registry.unregister(key("g", "t"), session);
        assertFalse(registry.hasMembers(key("g", "t")));
        assertNull(registry.select(key("g", "t")));
    }

    @Test
    void separatesShareNamesAndRemovesSession() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        MqttSession session = session("c1", "$share/g1/t/+");
        session.putSubscription(subscription("$share/g2/t/+"));
        registry.register(key("g1", "t/+"), session);
        registry.register(key("g2", "t/+"), session);

        assertEquals(2, registry.match("t/1").size());
        assertEquals(2, registry.count());

        registry.removeSession(session);
        assertFalse(registry.hasMembers(key("g1", "t/+")));
        assertFalse(registry.hasMembers(key("g2", "t/+")));
        assertTrue(registry.match("t/1").isEmpty());
    }

    @Test
    void matchCacheIsInvalidatedOnRegistrationChange() {
        DefaultSharedSubscriptionRegistry registry = new DefaultSharedSubscriptionRegistry();
        assertTrue(registry.match("t/1").isEmpty());

        MqttSession session = session("c1", "$share/g/t/+");
        registry.register(key("g", "t/+"), session);
        assertEquals(List.of(key("g", "t/+")), registry.match("t/1"));

        registry.unregister(key("g", "t/+"), session);
        assertTrue(registry.match("t/1").isEmpty());
    }

    private static SharedSubscriptionRegistry.SharedKey key(String shareName, String filter) {
        return new SharedSubscriptionRegistry.SharedKey(shareName, filter);
    }

    private static Subscription subscription(String fullFilter) {
        return new Subscription(fullFilter, MqttQoS.AT_LEAST_ONCE, false, false,
                MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null);
    }

    private static MqttSession session(String clientId, String fullFilter) {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        session.setClientId(clientId);
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        session.setStatus(SessionStatus.ONLINE);
        session.putSubscription(subscription(fullFilter));
        return session;
    }
}
