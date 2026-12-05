package plus.jmqx.broker.cluster;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.HeapMqttMessage;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.PublishProperties;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * 集群接收侧消息转换测试
 *
 * <p>重点验证过期时间只按发送端接收时刻折算一次，下游用 wrapper timestamp 还原时
 * 不会重复扣减传输延迟。
 *
 * @author maxid
 * @since 2026/12/6
 */
class ClusterReceiverTest {

    private static final long RECEIVED_AT = 1_000_000L;

    private static HeapMqttMessage heap(PublishProperties properties) {
        return HeapMqttMessage.builder()
                .timestamp(RECEIVED_AT)
                .clientId("c1")
                .topic("t/1")
                .qos(0)
                .retain(false)
                .message("payload")
                .properties(properties)
                .build();
    }

    /**
     * 以发送端接收时刻为基准改写剩余秒，wrapper timestamp 亦使用同一基准
     *
     * @throws Exception 断言异常
     */
    @Test
    void expiryIsConvertedExactlyOnceAgainstSenderReceiveTime() {
        long expiryAt = RECEIVED_AT + 60_000L;
        HeapMqttMessage heap = heap(new PublishProperties(
                null, null, null, null, List.of(), expiryAt, List.of()));

        MessageWrapper<MqttMessage> wrapper = ClusterReceiver.getMqttMessage(
                heap, ClusterMessage.ClusterEvent.PUBLISH);
        MqttPublishMessage publish = (MqttPublishMessage) wrapper.getMessage();
        try {
            assertEquals(RECEIVED_AT, wrapper.getTimestamp());
            MqttProperties delivery = publish.variableHeader().properties();
            assertEquals(60, ((MqttProperties.IntegerProperty) delivery.getProperty(
                    PUBLICATION_EXPIRY_INTERVAL.value())).value().intValue());

            // 下游以同一时间基准还原：expiryAt = receivedAt + interval，未被提前扣减
            PublishProperties restored = PublishProperties.fromPublish(publish, wrapper.getTimestamp());
            assertEquals(expiryAt, restored.expiryAtMillis());
        } finally {
            MessageUtils.safeRelease(publish);
        }
    }

    /**
     * 空属性回退为 NO_PROPERTIES
     */
    @Test
    void nullPropertiesFallBackToNoProperties() {
        HeapMqttMessage heap = heap(null);

        MessageWrapper<MqttMessage> wrapper = ClusterReceiver.getMqttMessage(
                heap, ClusterMessage.ClusterEvent.PUBLISH);
        MqttPublishMessage publish = (MqttPublishMessage) wrapper.getMessage();
        try {
            assertSame(MqttProperties.NO_PROPERTIES, publish.variableHeader().properties());
        } finally {
            MessageUtils.safeRelease(publish);
        }
    }

}
