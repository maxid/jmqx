package plus.jmqx.broker.cluster;

import io.scalecube.cluster.transport.api.Message;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.HeapMqttMessage;
import plus.jmqx.broker.mqtt.message.PublishProperties;
import plus.jmqx.broker.mqtt.message.UserPropertyPair;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 集群消息编解码往返测试
 *
 * <p>验证 {@link PublishProperties} 作为集群传输值对象可以完整序列化/反序列化，
 * 覆盖 MQTT 5 PUBLISH 的全部可持久化属性、重复 User Property 的顺序以及二进制内容。
 *
 * @author maxid
 * @since 2026/12/6
 */
class ClusterMessageCodecTest {

    private final JacksonMessageCodec codec = new JacksonMessageCodec();

    /**
     * 非空属性：所有字段、顺序、重复 key、二进制与过期时间均应原样往返
     *
     * @throws Exception 编解码异常
     */
    @Test
    void roundTripsAllPublishProperties() throws Exception {
        long expiryAtMillis = System.currentTimeMillis() + 60_000L;
        PublishProperties properties = new PublishProperties(
                1,
                "application/json",
                "r/topic",
                new byte[]{1, 2},
                List.of(new UserPropertyPair("trace", "a"), new UserPropertyPair("trace", "b")),
                expiryAtMillis,
                List.of());
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(123456789L)
                .clientId("c1")
                .topic("t/1")
                .qos(1)
                .retain(true)
                .message("payload")
                .properties(properties)
                .build();
        ClusterMessage clusterMessage = new ClusterMessage(heap, ClusterMessage.ClusterEvent.PUBLISH);

        Message decoded = roundTrip(Message.withData(clusterMessage).build());

        ClusterMessage decodedCluster = assertInstanceOf(ClusterMessage.class, decoded.data());
        assertEquals(ClusterMessage.ClusterEvent.PUBLISH, decodedCluster.getClusterEvent());
        HeapMqttMessage decodedHeap = assertInstanceOf(HeapMqttMessage.class, decodedCluster.getMessage());
        assertEquals(123456789L, decodedHeap.getTimestamp());
        assertEquals("c1", decodedHeap.getClientId());
        assertEquals("t/1", decodedHeap.getTopic());
        assertEquals(1, decodedHeap.getQos());
        assertTrue(decodedHeap.isRetain());
        assertEquals("payload", decodedHeap.getMessage());

        PublishProperties decodedProperties = assertInstanceOf(PublishProperties.class,
                decodedHeap.getProperties());
        assertEquals(1, decodedProperties.getPayloadFormat());
        assertEquals("application/json", decodedProperties.getContentType());
        assertEquals("r/topic", decodedProperties.getResponseTopic());
        assertArrayEquals(new byte[]{1, 2}, decodedProperties.getCorrelationData());
        assertEquals(2, decodedProperties.getUserProperties().size());
        assertEquals("trace", decodedProperties.getUserProperties().get(0).key());
        assertEquals("a", decodedProperties.getUserProperties().get(0).value());
        assertEquals("trace", decodedProperties.getUserProperties().get(1).key());
        assertEquals("b", decodedProperties.getUserProperties().get(1).value());
        assertEquals(expiryAtMillis, decodedProperties.expiryAtMillis());
        assertEquals(List.of(), decodedProperties.getSubscriptionIdentifiers());
    }

    /**
     * 空属性：字段保持空值，订阅标识为空列表
     *
     * @throws Exception 编解码异常
     */
    @Test
    void roundTripsEmptyPublishProperties() throws Exception {
        PublishProperties properties = new PublishProperties(
                null, null, null, null, List.of(), null, List.of());
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(1L)
                .clientId("c2")
                .topic("t/2")
                .qos(0)
                .retain(false)
                .message("payload")
                .properties(properties)
                .build();

        Message decoded = roundTrip(Message.withData(
                new ClusterMessage(heap, ClusterMessage.ClusterEvent.PUBLISH)).build());

        ClusterMessage decodedCluster = assertInstanceOf(ClusterMessage.class, decoded.data());
        HeapMqttMessage decodedHeap = assertInstanceOf(HeapMqttMessage.class, decodedCluster.getMessage());
        PublishProperties decodedProperties = assertInstanceOf(PublishProperties.class,
                decodedHeap.getProperties());
        assertNull(decodedProperties.getPayloadFormat());
        assertNull(decodedProperties.getContentType());
        assertNull(decodedProperties.getResponseTopic());
        assertNull(decodedProperties.getCorrelationData());
        assertTrue(decodedProperties.getUserProperties().isEmpty());
        assertNull(decodedProperties.expiryAtMillis());
        assertTrue(decodedProperties.getSubscriptionIdentifiers().isEmpty());
    }

    /**
     * 订阅标识与 null 属性：后者即使出现在报文中也应安全往返
     *
     * @throws Exception 编解码异常
     */
    @Test
    void roundTripsSubscriptionIdentifiersAndNullProperties() throws Exception {
        PublishProperties properties = new PublishProperties(
                null, null, null, null, List.of(), null, List.of(3, 9));
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(2L)
                .clientId("c3")
                .topic("t/3")
                .qos(1)
                .retain(false)
                .message("payload")
                .properties(properties)
                .build();

        ClusterMessage decodedCluster = assertInstanceOf(ClusterMessage.class,
                roundTrip(Message.withData(
                        new ClusterMessage(heap, ClusterMessage.ClusterEvent.PUBLISH)).build()).data());
        HeapMqttMessage decodedHeap = assertInstanceOf(HeapMqttMessage.class, decodedCluster.getMessage());
        assertEquals(List.of(3, 9), decodedHeap.getProperties().getSubscriptionIdentifiers());

        HeapMqttMessage withoutProperties = HeapMqttMessage.builder()
                .timestamp(3L)
                .clientId("c4")
                .topic("t/4")
                .qos(0)
                .retain(false)
                .message("payload")
                .build();
        ClusterMessage nullCluster = assertInstanceOf(ClusterMessage.class,
                roundTrip(Message.withData(
                        new ClusterMessage(withoutProperties, ClusterMessage.ClusterEvent.PUBLISH)).build()).data());
        assertNull(assertInstanceOf(HeapMqttMessage.class, nullCluster.getMessage()).getProperties());
    }

    /**
     * 共享发布字段与目标节点应原样往返
     *
     * @throws Exception 编解码异常
     */
    @Test
    void roundTripsSharedPublishFieldsAndTargetNode() throws Exception {
        HeapMqttMessage heap = HeapMqttMessage.builder()
                .timestamp(4L)
                .clientId("c5")
                .topic("t/5")
                .qos(1)
                .retain(false)
                .message("payload")
                .shareName("g")
                .shareFilter("t/+")
                .build();
        ClusterMessage clusterMessage = new ClusterMessage(
                heap, ClusterMessage.ClusterEvent.PUBLISH_SHARED);
        clusterMessage.setTargetNode("ns:node-2");

        ClusterMessage decoded = assertInstanceOf(ClusterMessage.class,
                roundTrip(Message.withData(clusterMessage).build()).data());

        assertEquals(ClusterMessage.ClusterEvent.PUBLISH_SHARED, decoded.getClusterEvent());
        assertEquals("ns:node-2", decoded.getTargetNode());
        HeapMqttMessage decodedHeap = assertInstanceOf(HeapMqttMessage.class, decoded.getMessage());
        assertEquals("g", decodedHeap.getShareName());
        assertEquals("t/+", decodedHeap.getShareFilter());
    }

    private Message roundTrip(Message message) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        codec.serialize(message, out);
        return codec.deserialize(new ByteArrayInputStream(out.toByteArray()));
    }

}
