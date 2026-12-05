package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttSessionQos2CacheTest {

    @Test
    void storesExpiryDeadlineWithCachedMessage() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                false, 7, "q2/t", Unpooled.wrappedBuffer(new byte[]{1}));

        assertTrue(session.cacheQos2Msg(7, message, 5000L));
        assertTrue(session.existQos2Msg(7));
        MqttSession.Qos2CacheEntry entry = session.removeQos2CacheEntry(7);
        assertSame(message, entry.message());
        assertEquals(5000L, entry.expiryAtMillis().longValue());
        assertFalse(session.existQos2Msg(7));
        assertNull(session.removeQos2Msg(7));
        message.release();
    }

    @Test
    void legacyCacheMethodUsesNoExpiry() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        MqttPublishMessage message = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                false, 8, "q2/t", Unpooled.wrappedBuffer(new byte[]{1}));

        assertTrue(session.cacheQos2Msg(8, message));
        assertNull(session.removeQos2CacheEntry(8).expiryAtMillis());
        message.release();
    }

    @Test
    void closeReleasesCachedMessages() {
        MqttSession session = MqttConnection.init(null, null).currentSession();
        MqttPublishMessage withExpiry = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                false, 9, "q2/t", Unpooled.wrappedBuffer(new byte[]{1}));
        MqttPublishMessage noExpiry = MqttMessageBuilder.publishMessage(false, MqttQoS.EXACTLY_ONCE,
                false, 10, "q2/t", Unpooled.wrappedBuffer(new byte[]{2}));

        assertTrue(session.cacheQos2Msg(9, withExpiry, 5000L));
        assertTrue(session.cacheQos2Msg(10, noExpiry));
        session.close();

        assertEquals(0, withExpiry.refCnt());
        assertEquals(0, noExpiry.refCnt());
        assertFalse(session.existQos2Msg(9));
    }
}
