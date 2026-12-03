package plus.jmqx.broker.cluster;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.message.CloseMqttMessage;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertNull;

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

}
