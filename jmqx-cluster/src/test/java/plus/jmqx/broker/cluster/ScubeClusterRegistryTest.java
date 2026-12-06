package plus.jmqx.broker.cluster;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.CloseMqttMessage;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ScubeClusterRegistryTest {

    @Test
    void closeEventIsNeverRoutedBySessionTable() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        Field local = ScubeClusterRegistry.class.getDeclaredField("localNodeId");
        local.setAccessible(true);
        local.set(registry, "ns:B");
        registry.registerSession("c1");
        CloseMqttMessage close = new CloseMqttMessage();
        close.setClientId("c1");

        assertNull(registry.resolveTargetNode(new ClusterMessage(close)));
    }

    @Test
    void sharedRoutesResolveMatchingFiltersAndExcludeLocalNode() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        registry.subscribeSharedTopic("g", "t/+", "ns:B");
        registry.subscribeSharedTopic("g", "t/+", "ns:A");
        registry.subscribeSharedTopic("h", "other/#", "ns:C");

        List<ClusterRegistry.SharedRoute> routes = registry.resolveSharedRoutes("t/1");

        assertEquals(1, routes.size());
        assertEquals("g", routes.get(0).shareName());
        assertEquals("t/+", routes.get(0).filter());
        assertEquals(Set.of("ns:B"), routes.get(0).nodeIds());
    }

    @Test
    void unsubscribeSharedTopicRemovesOnlyLastNode() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        registry.subscribeSharedTopic("g", "t/+", "ns:B");
        registry.subscribeSharedTopic("g", "t/+", "ns:C");

        registry.unsubscribeSharedTopic("g", "t/+", "ns:B");
        assertEquals(1, registry.resolveSharedRoutes("t/1").size());
        assertEquals(Set.of("ns:C"), registry.resolveSharedRoutes("t/1").get(0).nodeIds());

        registry.unsubscribeSharedTopic("g", "t/+", "ns:C");
        assertTrue(registry.resolveSharedRoutes("t/1").isEmpty());
    }

    @Test
    void sharedTargetNodeOverridesOtherRouting() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        ClusterMessage message = new ClusterMessage(new Object(), ClusterMessage.ClusterEvent.PUBLISH_SHARED);
        message.setTargetNode("ns:B");
        assertEquals("ns:B", registry.resolveTargetNode(message));
    }

    @Test
    void removeSharedRouteByNodeClearsItsRoutes() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        registry.subscribeSharedTopic("g", "t/+", "ns:B");
        registry.subscribeSharedTopic("h", "#", "ns:B");

        registry.removeSharedRouteByNode("ns:B");

        assertTrue(registry.resolveSharedRoutes("t/1").isEmpty());
    }

    private static void setLocalNode(ScubeClusterRegistry registry, String nodeId) throws Exception {
        Field field = ScubeClusterRegistry.class.getDeclaredField("localNodeId");
        field.setAccessible(true);
        field.set(registry, nodeId);
    }

}
