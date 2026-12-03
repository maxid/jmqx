package plus.jmqx.broker.mqtt.util;

import io.netty.handler.codec.mqtt.MqttProperties;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class MqttPropertiesUtilsTest {

    @Test
    void readsIntegerStringBinaryAndUserProperties() {
        MqttProperties props = new MqttProperties();
        props.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL.value(), 30));
        props.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "text/plain"));
        props.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.CORRELATION_DATA.value(), "cid".getBytes(StandardCharsets.UTF_8)));
        props.add(new MqttProperties.UserProperty("tenant", "t1"));
        props.add(new MqttProperties.UserProperty("trace", "tr-1"));

        assertEquals(30, MqttPropertiesUtils.getInt(
                props, MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL));
        assertEquals("text/plain", MqttPropertiesUtils.getString(
                props, MqttProperties.MqttPropertyType.CONTENT_TYPE));
        assertArrayEquals("cid".getBytes(StandardCharsets.UTF_8), MqttPropertiesUtils.getBinary(
                props, MqttProperties.MqttPropertyType.CORRELATION_DATA));
        Map<String, String> user = MqttPropertiesUtils.getUserProperties(props);
        assertEquals("t1", user.get("tenant"));
        assertEquals("tr-1", user.get("trace"));
        assertNull(MqttPropertiesUtils.getString(
                props, MqttProperties.MqttPropertyType.RESPONSE_TOPIC));
    }

    @Test
    void unsignedSessionExpirySupportsMaxValue() {
        MqttProperties props = new MqttProperties();
        props.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), -1));
        assertEquals(4294967295L, MqttPropertiesUtils.getUnsignedInt(
                props, MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL));
    }

}
