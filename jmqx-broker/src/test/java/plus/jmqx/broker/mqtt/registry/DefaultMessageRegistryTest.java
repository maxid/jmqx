package plus.jmqx.broker.mqtt.registry;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.RetainMessage;
import plus.jmqx.broker.mqtt.message.SessionMessage;
import plus.jmqx.broker.mqtt.registry.impl.DefaultMessageRegistry;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultMessageRegistryTest {

    @Test
    void dropsExpiredOfflineMessagesOnRead() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                false, 1, "o/t", Unpooled.wrappedBuffer(new byte[]{1}));
        try {
            SessionMessage stored = SessionMessage.of("c1", source, System.currentTimeMillis());
            registry.saveSessionMessage(stored);
            // 入队后再改为已过期，验证读取侧过滤而非入队侧丢弃
            stored.setProperties(stored.getProperties().withExpiryAt(1L));
            assertTrue(registry.getSessionMessage("c1").isEmpty());
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void dropsExpiredRetainedMessagesOnRead() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 1));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                true, 1, "r/t", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        try {
            RetainMessage stored = RetainMessage.of(source, System.currentTimeMillis());
            registry.saveRetainMessage(stored);
            // 存入后再改为已过期，验证读取侧惰性清理而非入队侧过滤
            stored.setProperties(stored.getProperties().withExpiryAt(1L));
            List<RetainMessage> result = registry.getRetainMessage("r/t");
            assertEquals(0, result.size());
        } finally {
            MessageUtils.safeRelease(source);
        }
    }

    @Test
    void wildcardRetainReadRemovesExpiredEntries() {
        DefaultMessageRegistry registry = new DefaultMessageRegistry();
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 30));
        MqttPublishMessage source = MqttMessageBuilder.publishMessage(false, MqttQoS.AT_LEAST_ONCE,
                true, 1, "r/a", Unpooled.wrappedBuffer(new byte[]{1}), properties);
        try {
            RetainMessage stored = RetainMessage.of(source, System.currentTimeMillis());
            registry.saveRetainMessage(stored);
            stored.setProperties(stored.getProperties().withExpiryAt(1L));

            assertTrue(registry.getRetainMessage("r/#").isEmpty());
            assertTrue(registry.getRetainMessage("r/a").isEmpty());
        } finally {
            MessageUtils.safeRelease(source);
        }
    }
}
