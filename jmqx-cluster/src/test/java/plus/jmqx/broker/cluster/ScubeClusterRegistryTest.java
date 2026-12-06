package plus.jmqx.broker.cluster;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.CloseMqttMessage;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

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

    @Test
    void sharedRouteCacheInvalidatedOnSubscribe() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        registry.subscribeSharedTopic("g", "t/+", "ns:B");

        // 热缓存一次
        assertEquals(1, registry.resolveSharedRoutes("t/1").size());

        registry.subscribeSharedTopic("h", "t/+", "ns:C");

        assertEquals(2, registry.resolveSharedRoutes("t/1").size());
    }

    @Test
    void removedNodeTombstoneBlocksLateSubscribeUntilAdded() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        registry.nodeRemoved("ns:B");
        registry.subscribeSharedTopic("g", "t/+", "ns:B");
        assertTrue(registry.resolveSharedRoutes("t/1").isEmpty());

        registry.nodeAdded("ns:B");
        registry.subscribeSharedTopic("g", "t/+", "ns:B");
        assertEquals(Set.of("ns:B"), registry.resolveSharedRoutes("t/1").get(0).nodeIds());
    }

    @Test
    void concurrentSubscribeAndRemoveKeepsRouteConsistent() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            List<Callable<Void>> tasks = List.of(
                    () -> {
                        for (int i = 0; i < 500; i++) {
                            registry.subscribeSharedTopic("g", "t/+", "ns:B");
                        }
                        return null;
                    },
                    () -> {
                        for (int i = 0; i < 500; i++) {
                            registry.removeSharedRouteByNode("ns:B");
                        }
                        return null;
                    });
            for (Future<?> future : executor.invokeAll(tasks, 10, TimeUnit.SECONDS)) {
                future.get();
            }
        } finally {
            executor.shutdownNow();
        }

        registry.subscribeSharedTopic("g", "t/+", "ns:B");
        assertEquals(Set.of("ns:B"), registry.resolveSharedRoutes("t/1").get(0).nodeIds());
    }

    private static void setLocalNode(ScubeClusterRegistry registry, String nodeId) throws Exception {
        Field field = ScubeClusterRegistry.class.getDeclaredField("localNodeId");
        field.setAccessible(true);
        field.set(registry, nodeId);
    }

}
