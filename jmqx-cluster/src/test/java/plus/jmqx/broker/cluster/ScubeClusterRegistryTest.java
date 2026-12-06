package plus.jmqx.broker.cluster;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.CloseMqttMessage;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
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
    void staleCacheEntryIsRejectedByVersion() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        // 真实路由：h -> ns:B
        registry.subscribeSharedTopic("h", "t/+", "ns:B");

        // 注入陈旧缓存：版本 -1，keys 指向不存在的 g
        @SuppressWarnings("unchecked")
        Map<String, Map<String, Object>> cache =
                (Map<String, Map<String, Object>>) getField(registry, "sharedMatchCache");
        Map<String, Object> bucket = cache.computeIfAbsent("t", ignored -> new ConcurrentHashMap<>());
        Class<?> cachedMatch = Class.forName(
                "plus.jmqx.broker.cluster.ScubeClusterRegistry$CachedSharedMatch");
        Constructor<?> constructor = cachedMatch.getDeclaredConstructor(long.class, Set.class);
        constructor.setAccessible(true);
        bucket.put("t/1", constructor.newInstance(-1L,
                Set.of(new SharedSubscriptionRegistry.SharedKey("g", "t/+"))));

        List<ClusterRegistry.SharedRoute> routes = registry.resolveSharedRoutes("t/1");

        // 版本检查缺失时会读陈旧 g 并返回空
        assertEquals(1, routes.size());
        assertEquals("h", routes.get(0).shareName());
        assertEquals(Set.of("ns:B"), routes.get(0).nodeIds());
    }

    @Test
    void removedNodeTombstoneSuppressesThenRestoresStoredRoute() throws Exception {
        ScubeClusterRegistry registry = new ScubeClusterRegistry();
        setLocalNode(registry, "ns:A");
        registry.subscribeSharedTopic("g", "t/+", "ns:B");
        registry.subscribeSharedTopic("g", "t/+", "ns:C");

        registry.nodeRemoved("ns:B");
        // 迟到订阅仍应被存储，而不是被丢弃
        registry.subscribeSharedTopic("g", "t/+", "ns:B");

        List<ClusterRegistry.SharedRoute> suppressed = registry.resolveSharedRoutes("t/1");
        assertEquals(1, suppressed.size());
        assertEquals(Set.of("ns:C"), suppressed.get(0).nodeIds());

        registry.nodeAdded("ns:B");

        // 无需重新 subscribe，清墓碑后路由自然恢复
        List<ClusterRegistry.SharedRoute> restored = registry.resolveSharedRoutes("t/1");
        assertEquals(1, restored.size());
        assertEquals(Set.of("ns:B", "ns:C"), restored.get(0).nodeIds());
    }

    @Test
    void concurrentSubscribeAndRemoveKeepsIndexConsistent() throws Exception {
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

        // 在任何修复性 subscribe 之前校验多结构不变量
        @SuppressWarnings("unchecked")
        Map<SharedSubscriptionRegistry.SharedKey, Set<String>> topicNodes =
                (Map<SharedSubscriptionRegistry.SharedKey, Set<String>>)
                        getField(registry, "sharedTopicNodes");
        @SuppressWarnings("unchecked")
        Map<String, Set<SharedSubscriptionRegistry.SharedKey>> prefixIndex =
                (Map<String, Set<SharedSubscriptionRegistry.SharedKey>>)
                        getField(registry, "sharedPrefixIndex");
        for (SharedSubscriptionRegistry.SharedKey key : topicNodes.keySet()) {
            Set<SharedSubscriptionRegistry.SharedKey> indexed =
                    prefixIndex.get(prefixOf(key.baseFilter()));
            assertTrue(indexed != null && indexed.contains(key),
                    "prefix index missing key " + key);
        }
        for (Set<SharedSubscriptionRegistry.SharedKey> keys : prefixIndex.values()) {
            for (SharedSubscriptionRegistry.SharedKey key : keys) {
                assertTrue(topicNodes.containsKey(key),
                        "prefix index references unknown key " + key);
            }
        }

        registry.subscribeSharedTopic("g", "t/+", "ns:B");
        assertEquals(Set.of("ns:B"), registry.resolveSharedRoutes("t/1").get(0).nodeIds());
    }

    private static Object getField(ScubeClusterRegistry registry, String name) throws Exception {
        Field field = ScubeClusterRegistry.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(registry);
    }

    private static String prefixOf(String filter) {
        if (filter == null || filter.isEmpty()) {
            return "";
        }
        int idx = filter.indexOf('/');
        return idx < 0 ? filter : (idx > 0 ? filter.substring(0, idx) : "/");
    }

    private static void setLocalNode(ScubeClusterRegistry registry, String nodeId) throws Exception {
        Field field = ScubeClusterRegistry.class.getDeclaredField("localNodeId");
        field.setAccessible(true);
        field.set(registry, nodeId);
    }

}
