package plus.jmqx.broker.mqtt.util;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class MessageUtilsTest {

    @Test
    void rewritesExpiryToRemainingSecondsAndStripsAliasAndSourceIdentifier() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 10));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.TOPIC_ALIAS.value(), 3));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 9));
        properties.add(new MqttProperties.UserProperty("k", "v"));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 1, "m/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        MqttProperties extras = new MqttProperties();
        extras.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 7));

        MqttPublishMessage wrapped = MessageUtils.wrapPublishMessage(source, MqttQoS.AT_LEAST_ONCE,
                2, MqttVersion.MQTT_5.protocolLevel(), false, extras, 11000L, 4500L);
        try {
            MqttProperties result = wrapped.variableHeader().properties();
            assertEquals(7L, ((MqttProperties.IntegerProperty) result.getProperty(
                    MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value())).value().longValue());
            assertNull(result.getProperty(MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()));
            assertEquals(1, result.getProperties(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()).size());
            assertEquals(7, ((MqttProperties.IntegerProperty) result.getProperty(
                    MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())).value().intValue());
            assertEquals("v", ((MqttProperties.UserProperty) result.getProperties(
                    MqttProperties.MqttPropertyType.USER_PROPERTY.value()).get(0)).value().value);
        } finally {
            MessageUtils.safeRelease(wrapped);
            MessageUtils.safeRelease(source);
        }
    }
}
