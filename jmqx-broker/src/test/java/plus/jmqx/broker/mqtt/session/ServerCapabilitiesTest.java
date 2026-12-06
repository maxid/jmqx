package plus.jmqx.broker.mqtt.session;

import io.netty.handler.codec.mqtt.MqttProperties;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.MAXIMUM_QOS;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.RETAIN_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SERVER_KEEP_ALIVE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER_AVAILABLE;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.WILDCARD_SUBSCRIPTION_AVAILABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServerCapabilitiesTest {

    private static int intProperty(MqttProperties properties, MqttProperties.MqttPropertyType type) {
        return ((MqttProperties.IntegerProperty) properties.getProperty(type.value())).value();
    }

    @Test
    void defaultsMatchBrokerConfiguration() {
        ServerCapabilities capabilities = ServerCapabilities.from(new MqttConfiguration());

        assertEquals(4194304, capabilities.maximumPacketSize());
        assertEquals(65535, capabilities.receiveMaximum());
        assertEquals(2, capabilities.maximumQos());
        assertEquals(16, capabilities.topicAliasMaximum());
        assertNull(capabilities.serverKeepAliveSeconds());
        assertTrue(capabilities.retainAvailable());
        assertTrue(capabilities.sharedSubscriptionAvailable());
        assertTrue(capabilities.wildcardSubscriptionAvailable());
        assertTrue(capabilities.subscriptionIdentifierAvailable());
    }

    @Test
    void invalidConfigurationValuesAreNormalized() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMessageMaxSize(0);
        config.setReceiveMaximum(0);
        config.setMaximumQos(3);
        config.setTopicAliasMaximum(-1);
        config.setServerKeepAliveSeconds(-5L);

        ServerCapabilities capabilities = ServerCapabilities.from(config);

        assertEquals(4194304, capabilities.maximumPacketSize());
        assertEquals(65535, capabilities.receiveMaximum());
        assertEquals(2, capabilities.maximumQos());
        assertEquals(16, capabilities.topicAliasMaximum());
        assertNull(capabilities.serverKeepAliveSeconds());
    }

    @Test
    void connackPropertiesContainAllConfiguredCapabilities() {
        MqttConfiguration config = new MqttConfiguration();
        config.setMessageMaxSize(1024);
        config.setReceiveMaximum(10);
        config.setMaximumQos(1);
        config.setTopicAliasMaximum(4);
        config.setServerKeepAliveSeconds(30L);

        MqttProperties properties = ServerCapabilities.from(config).toConnackProperties();

        assertEquals(1, intProperty(properties, MAXIMUM_QOS));
        assertEquals(1024, intProperty(properties, MAXIMUM_PACKET_SIZE));
        assertEquals(10, intProperty(properties, RECEIVE_MAXIMUM));
        assertEquals(4, intProperty(properties, TOPIC_ALIAS_MAXIMUM));
        assertEquals(30, intProperty(properties, SERVER_KEEP_ALIVE));
        assertEquals(1, intProperty(properties, RETAIN_AVAILABLE));
        assertEquals(1, intProperty(properties, SHARED_SUBSCRIPTION_AVAILABLE));
    }

    @Test
    void serverKeepAliveIsOmittedWhenNotConfigured() {
        MqttProperties properties = ServerCapabilities.defaults().toConnackProperties();

        assertNull(properties.getProperty(SERVER_KEEP_ALIVE.value()));
    }

    @Test
    void maximumQosTwoIsOmittedFromConnack() {
        ServerCapabilities capabilities = ServerCapabilities.defaults();

        assertEquals(2, capabilities.maximumQos());
        assertNull(capabilities.toConnackProperties().getProperty(MAXIMUM_QOS.value()));
    }

    @Test
    void topicAliasMaximumZeroIsAdvertisedAsZero() {
        MqttConfiguration config = new MqttConfiguration();
        config.setTopicAliasMaximum(0);

        MqttProperties properties = ServerCapabilities.from(config).toConnackProperties();

        assertEquals(0, intProperty(properties, TOPIC_ALIAS_MAXIMUM));
    }

    @Test
    void upperBoundsAreCapped() {
        MqttConfiguration config = new MqttConfiguration();
        config.setReceiveMaximum(65536);
        config.setTopicAliasMaximum(70000);
        config.setServerKeepAliveSeconds(70000L);

        ServerCapabilities capabilities = ServerCapabilities.from(config);

        assertEquals(65535, capabilities.receiveMaximum());
        assertEquals(65535, capabilities.topicAliasMaximum());
        assertEquals(65535L, capabilities.serverKeepAliveSeconds());
    }

    @Test
    void keepAliveZeroIsAdvertised() {
        MqttConfiguration config = new MqttConfiguration();
        config.setServerKeepAliveSeconds(0L);

        MqttProperties properties = ServerCapabilities.from(config).toConnackProperties();

        assertEquals(0, intProperty(properties, SERVER_KEEP_ALIVE));
    }

    @Test
    void nullConfigurationUsesDefaults() {
        assertEquals(ServerCapabilities.defaults(), ServerCapabilities.from(null));
    }

    @Test
    void nullFieldsUseDefaults() {
        MqttConfiguration config = new MqttConfiguration();
        config.setReceiveMaximum(null);
        config.setMaximumQos(null);
        config.setTopicAliasMaximum(null);
        config.setMessageMaxSize(null);

        assertEquals(ServerCapabilities.defaults(), ServerCapabilities.from(config));
    }

    @Test
    void connAckAdvertisesWildcardAndSubscriptionIdentifier() {
        MqttProperties properties = ServerCapabilities.defaults().toConnackProperties();
        assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.WILDCARD_SUBSCRIPTION_AVAILABLE.value())).value());
        assertEquals(1, ((MqttProperties.IntegerProperty) properties.getProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER_AVAILABLE.value())).value());
    }

    @Test
    void connackPropertiesReflectExplicitCapabilityFlags() {
        ServerCapabilities capabilities =
                new ServerCapabilities(1024, 10, 2, 4, null, true, false, true, false);

        MqttProperties properties = capabilities.toConnackProperties();

        assertEquals(1, intProperty(properties, WILDCARD_SUBSCRIPTION_AVAILABLE));
        assertEquals(0, intProperty(properties, SHARED_SUBSCRIPTION_AVAILABLE));
        assertEquals(0, intProperty(properties, SUBSCRIPTION_IDENTIFIER_AVAILABLE));
    }
}
