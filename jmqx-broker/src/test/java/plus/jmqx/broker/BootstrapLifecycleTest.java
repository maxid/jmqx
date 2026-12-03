package plus.jmqx.broker;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Bootstrap 生命周期测试
 *
 * @author maxid
 * @since 2026/12/3
 */
class BootstrapLifecycleTest {

    @Test
    void shutdownBeforeStartDoesNotCreateNamespaceContext() {
        MqttConfiguration config = new MqttConfiguration();
        String namespace = "jmqx-lifecycle-" + UUID.randomUUID();
        config.getClusterConfig().setNamespace(namespace);
        Bootstrap bootstrap = new Bootstrap(config);

        bootstrap.shutdown();

        assertNull(NamespaceContextHolder.find(namespace, config.getClusterConfig().getNode()));
    }

}
