package plus.jmqx.broker.cluster;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.HeapMqttMessage;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.PublishProperties;
import plus.jmqx.broker.mqtt.message.SharedGroup;
import plus.jmqx.broker.mqtt.util.MessageUtils;

import java.util.List;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
            assertNull(wrapper.getSharedGroup());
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

    /**
     * timestamp 缺失（0）时回退到本节点当前时间，并保持后续折算基准一致
     */
    @Test
    void missingTimestampFallsBackToCurrentReceiveTime() {
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(0L)
                .clientId("c5")
                .topic("t/5")
                .qos(0)
                .retain(false)
                .message("payload")
                .build();

        long before = System.currentTimeMillis();
        MessageWrapper<MqttMessage> wrapper = ClusterReceiver.getMqttMessage(
                heap, ClusterMessage.ClusterEvent.PUBLISH);
        MqttPublishMessage publish = (MqttPublishMessage) wrapper.getMessage();
        try {
            assertTrue(wrapper.getTimestamp() >= before);
            assertTrue(wrapper.getTimestamp() <= System.currentTimeMillis());
        } finally {
            MessageUtils.safeRelease(publish);
        }
    }

    /**
     * 定向发布：设置 clientId，且不设置共享组
     */
    @Test
    void publishTargetPopulatesClientIdWithoutSharedGroup() {
        HeapMqttMessage heap = heap(null);

        MessageWrapper<MqttMessage> wrapper = ClusterReceiver.getMqttMessage(
                heap, ClusterMessage.ClusterEvent.PUBLISH_TARGET);
        MqttPublishMessage publish = (MqttPublishMessage) wrapper.getMessage();
        try {
            assertEquals(heap.getClientId(), wrapper.getClientId());
            assertNull(wrapper.getSharedGroup());
        } finally {
            MessageUtils.safeRelease(publish);
        }
    }

    /**
     * 共享发布缺少共享字段时在构造阶段快速失败
     */
    @Test
    void sharedPublishWithoutShareFieldsFailsFast() {
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(RECEIVED_AT)
                .clientId("publisher")
                .topic("t/1")
                .qos(0)
                .retain(false)
                .message("payload")
                .build();

        assertThrows(IllegalArgumentException.class,
                () -> ClusterReceiver.getMqttMessage(heap, ClusterMessage.ClusterEvent.PUBLISH_SHARED));
    }

    /**
     * 共享发布目标：填充 wrapper 共享组，但不设置 clientId
     */
    @Test
    void sharedPublishTargetPopulatesWrapperGroupWithoutClientId() {
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(RECEIVED_AT)
                .clientId("publisher")
                .topic("t/1")
                .qos(0)
                .retain(false)
                .message("payload")
                .shareName("g")
                .shareFilter("t/+")
                .build();

        MessageWrapper<MqttMessage> wrapper = ClusterReceiver.getMqttMessage(
                heap, ClusterMessage.ClusterEvent.PUBLISH_SHARED);
        MqttPublishMessage publish = (MqttPublishMessage) wrapper.getMessage();
        try {
            assertNull(wrapper.getClientId());
            assertEquals(new SharedGroup("g", "t/+"), wrapper.getSharedGroup());
        } finally {
            MessageUtils.safeRelease(publish);
        }
    }

}
