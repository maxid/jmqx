package plus.jmqx.broker;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.context.ContextHolder;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    @Test
    void shutdownReleasesBrokerThreads() throws Exception {
        Set<Thread> before = Thread.getAllStackTraces().keySet();
        MqttConfiguration config = new MqttConfiguration();
        config.setSslEnable(false);
        config.setPort(randomPort());
        config.setSecurePort(-1);
        config.setWebsocketPort(-1);
        config.setWebsocketSecurePort(-1);
        String namespace = "jmqx-shutdown-" + UUID.randomUUID();
        config.getClusterConfig().setNamespace(namespace);

        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(Duration.ofSeconds(10));

        ContextHolder holder = NamespaceContextHolder.get(namespace, config.getClusterConfig().getNode());
        // 强制创建 ACK 定时器线程与 dispatch/cluster 调度线程，验证关闭后全部退出
        holder.getContext().getTimeAckManager().newTimeout(timeout -> {
        }, 1, TimeUnit.HOURS);
        holder.getDispatchScheduler().schedule(() -> {
        });
        holder.getClusterScheduler().schedule(() -> {
        });

        bootstrap.shutdown();
        // 关闭必须可重复调用，且不得抛异常
        bootstrap.shutdown();

        assertTrue(holder.getDispatchScheduler().isDisposed(), "dispatch scheduler should be disposed");
        assertTrue(holder.getClusterScheduler().isDisposed(), "cluster scheduler should be disposed");
        assertTrue(holder.getPublishScheduler().isDisposed(), "publish scheduler should be disposed");
        assertTrue(holder.getControlScheduler().isDisposed(), "control scheduler should be disposed");

        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        List<Thread> leaked;
        do {
            leaked = Thread.getAllStackTraces().keySet().stream()
                    .filter(thread -> !before.contains(thread) && thread.isAlive())
                    .filter(thread -> {
                        String name = thread.getName();
                        return name.startsWith("jmqx-event-loop") || name.startsWith("jmqx-publish")
                                || name.startsWith("jmqx-control") || name.startsWith("jmqx-dispatch")
                                || name.startsWith("jmqx-cluster") || name.startsWith("jmqx-auth-io-")
                                || name.startsWith("jmqx-acl-io-") || name.startsWith("jmqx-ack");
                    })
                    .toList();
            if (leaked.isEmpty()) {
                return;
            }
            Thread.sleep(50);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("broker threads still alive: " + leaked);
    }

    private static int randomPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

}
