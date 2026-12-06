package plus.jmqx.broker.auth.enhanced;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.NettyOutbound;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnhancedAuthCoordinatorTest {

    private static MqttConfiguration config(int timeout, int maxRounds) {
        MqttConfiguration config = new MqttConfiguration();
        config.setEnhancedAuthTimeoutSeconds((long) timeout);
        config.setEnhancedAuthMaxRounds(maxRounds);
        return config;
    }

    private static EnhancedAuthCoordinator coordinator(MqttConfiguration config,
                                                       EnhancedAuthProvider provider) {
        return new EnhancedAuthCoordinator(new EnhancedAuthRegistry(List.of(provider)),
                new EnhancedAuthExecutor(config, 5), config);
    }

    private static MqttConnection connection(EmbeddedChannel channel) {
        return MqttConnection.init(writeThrough(channel), null);
    }

    /**
     * reactor-netty 的 {@code Connection.from(EmbeddedChannel)} 返回的 SimpleConnection
     * 其 outbound 为 unavailableOutbound，无法观察到实际写入，因此显式桥接到 {@link EmbeddedChannel}。
     *
     * @param channel 嵌入通道
     * @return 可写连接
     */
    private static Connection writeThrough(EmbeddedChannel channel) {
        return new Connection() {
            @Override
            public Channel channel() {
                return channel;
            }

            @Override
            public NettyOutbound outbound() {
                return new NettyOutbound() {
                    @Override
                    public ByteBufAllocator alloc() {
                        return channel.alloc();
                    }

                    @Override
                    public NettyOutbound send(Publisher<? extends ByteBuf> dataStream,
                                              Predicate<ByteBuf> predicate) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public NettyOutbound sendObject(Publisher<?> dataStream, Predicate<Object> predicate) {
                        Mono.from(dataStream).subscribe(channel::writeAndFlush);
                        return this;
                    }

                    @Override
                    public NettyOutbound sendObject(Object message) {
                        channel.writeAndFlush(message);
                        return this;
                    }

                    @Override
                    public <S> NettyOutbound sendUsing(Callable<? extends S> sourceInput,
                                                       BiFunction<? super Connection, ? super S, ?> mappedInput,
                                                       Consumer<? super S> sourceCleanup) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public NettyOutbound withConnection(Consumer<? super Connection> withConnection) {
                        withConnection.accept(writeThrough(channel));
                        return this;
                    }
                };
            }
        };
    }

    private static MqttProperties properties(String method, String data) {
        MqttProperties properties = new MqttProperties();
        if (method != null) {
            properties.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), method));
        }
        if (data != null) {
            properties.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(),
                    data.getBytes(StandardCharsets.UTF_8)));
        }
        return properties;
    }

    private static MqttMessage readAuth(EmbeddedChannel channel) {
        MqttMessage message = channel.readOutbound();
        assertNotNull(message, "expected AUTH outbound");
        assertEquals(MqttMessageType.AUTH, message.fixedHeader().messageType());
        return message;
    }

    private static String method(MqttMessage message) {
        MqttProperties properties = ((MqttReasonCodeAndPropertiesVariableHeader)
                message.variableHeader()).properties();
        return properties == null ? null : (String) properties
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value()).value();
    }

    private static String data(MqttMessage message) {
        MqttProperties properties = ((MqttReasonCodeAndPropertiesVariableHeader)
                message.variableHeader()).properties();
        byte[] bytes = properties == null ? null : (byte[]) properties
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value()).value();
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    @Test
    void continueThenSuccessCompletesConnect() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10),
                new ScriptedProvider(AuthStep.cont("server-1".getBytes(StandardCharsets.UTF_8)),
                        AuthStep.success("final".getBytes(StandardCharsets.UTF_8))));

        coordinator.startConnect(connection, "M", "first".getBytes(StandardCharsets.UTF_8),
                "client", "user", completion);

        MqttMessage first = readAuth(channel);
        assertEquals((byte) 0x18,
                ((MqttReasonCodeAndPropertiesVariableHeader) first.variableHeader()).reasonCode());
        assertEquals("M", method(first));
        assertEquals("server-1", data(first));
        assertEquals(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT,
                connection.getEnhancedAuthState().phase());

        coordinator.onAuth(connection, (byte) 0x18, properties("M", "final-input"));

        assertTrue(completion.success);
        assertArrayEquals("final".getBytes(StandardCharsets.UTF_8), completion.data);
        assertEquals(EnhancedAuthState.Phase.CONNECTED,
                connection.getEnhancedAuthState().phase());
    }

    @Test
    void failureStepFailsAndClearsState() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10),
                new ScriptedProvider(AuthStep.cont(new byte[]{1}),
                        AuthStep.failure((byte) 0x81)));

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        readAuth(channel);
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));

        assertTrue(completion.failure);
        assertEquals((byte) 0x81, completion.reasonCode);
        assertNull(connection.getEnhancedAuthState());
    }

    @Test
    void maxRoundsFailsExchange() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 2),
                new ScriptedProvider(AuthStep.cont(new byte[]{1}), AuthStep.cont(new byte[]{2}),
                        AuthStep.cont(new byte[]{3})));

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        readAuth(channel);
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));
        readAuth(channel);
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));

        assertTrue(completion.failure);
        assertEquals((byte) 0x87, completion.reasonCode);
    }

    @Test
    void timeoutFailsConnect() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(1, 10),
                new ScriptedProvider(AuthStep.cont(new byte[]{1})));

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        readAuth(channel);
        // EmbeddedEventLoop 不随墙钟推进，显式推进虚拟时间并执行到期任务
        channel.advanceTimeBy(1, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertTrue(completion.await(3, TimeUnit.SECONDS));
        assertEquals((byte) 0x87, completion.reasonCode);
    }

    @Test
    void pipelinedAuthWhileOffloadedIsProtocolError() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        EnhancedAuthProvider provider = new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "M";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> {
                    entered.countDown();
                    try {
                        release.await(3, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return AuthStep.cont(new byte[]{1});
                };
            }

            @Override
            public boolean requiresOffload() {
                return true;
            }
        };
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10), provider);

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));
        release.countDown();
        channel.runPendingTasks();

        assertFalse(channel.isActive());
        assertFalse(completion.success);
        assertFalse(completion.failure);
    }

    @Test
    void unknownMethodFailsWithoutWritingAuth() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10),
                new ScriptedProvider(AuthStep.cont(new byte[]{1})));

        coordinator.startConnect(connection, "other", new byte[0], "client", "user", completion);

        assertTrue(completion.failure);
        assertEquals((byte) 0x87, completion.reasonCode);
        assertNull(channel.readOutbound());
    }

    private static final class ScriptedProvider implements EnhancedAuthProvider {
        private final Deque<AuthStep> steps = new ArrayDeque<>();

        private ScriptedProvider(AuthStep... steps) {
            this.steps.addAll(List.of(steps));
        }

        @Override
        public String method() {
            return "M";
        }

        @Override
        public EnhancedAuthSession start(EnhancedAuthContext context) {
            return data -> steps.isEmpty() ? AuthStep.failure((byte) 0x87) : steps.poll();
        }
    }

    private static final class TestCompletion implements EnhancedAuthCompletion {
        private final CountDownLatch latch = new CountDownLatch(1);
        private volatile boolean success;
        private volatile boolean failure;
        private volatile byte reasonCode;
        private volatile byte[] data;

        @Override
        public void success(byte[] finalData) {
            this.data = finalData;
            this.success = true;
            latch.countDown();
        }

        @Override
        public void failure(byte reasonCode) {
            this.reasonCode = reasonCode;
            this.failure = true;
            latch.countDown();
        }

        private boolean await(long timeout, TimeUnit unit) throws InterruptedException {
            return latch.await(timeout, unit);
        }
    }
}
