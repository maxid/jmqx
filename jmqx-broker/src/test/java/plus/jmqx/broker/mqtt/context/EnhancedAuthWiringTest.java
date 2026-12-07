package plus.jmqx.broker.mqtt.context;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.mqtt.MqttConfiguration;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class EnhancedAuthWiringTest {

    private static int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static MqttConfiguration config(int port) {
        MqttConfiguration config = new MqttConfiguration();
        config.setSslEnable(false);
        config.setWiretap(false);
        config.setPort(port);
        config.setSecurePort(-1);
        config.setWebsocketPort(-1);
        config.setWebsocketSecurePort(-1);
        config.getClusterConfig().setNamespace("jmqx-wiring-" + UUID.randomUUID());
        return config;
    }

    private static EnhancedAuthProvider provider() {
        return new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "WIRING";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.failure((byte) 0x87);
            }
        };
    }

    @Test
    void explicitProvidersOverrideSpiDiscovery() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap bootstrap = new Bootstrap(config, null, null, null, List.of(provider()));
        bootstrap.start().block(Duration.ofSeconds(5));
        try {
            ReceiveContext<?> context = NamespaceContextHolder.get(
                            config.getClusterConfig().getNamespace(),
                            config.getClusterConfig().getNode())
                    .getContext();
            assertNotNull(context.getEnhancedAuthRegistry().find("WIRING"));
            assertNull(context.getEnhancedAuthRegistry().find("SCRAM-SHA-256"));
            assertNotNull(context.getEnhancedAuthExecutor());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void absentProviderListFallsBackToSpiRegistry() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(Duration.ofSeconds(5));
        try {
            ReceiveContext<?> context = NamespaceContextHolder.get(
                            config.getClusterConfig().getNamespace(),
                            config.getClusterConfig().getNode())
                    .getContext();
            // 测试 classpath 未注册 SPI provider，因此为空
            assertEquals(0, context.getEnhancedAuthRegistry().methods().size());
            assertNotNull(context.getEnhancedAuthExecutor());
        } finally {
            bootstrap.shutdown();
        }
    }
}
