package plus.jmqx.broker.auth.enhanced;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.EventLoop;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.metrics.impl.NoopMetricsManager;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.NettyOutbound;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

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

        // CONNECT 阶段协议错误交由 ConnectProcessor 回 CONNACK，不写 DISCONNECT
        assertTrue(completion.failure);
        assertEquals((byte) 0x82, completion.reasonCode);
        assertFalse(completion.success);
        assertTrue(channel.isActive());
        assertNull(channel.readOutbound());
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

    @Test
    void offloadStartClosedBeforeCallbackClosesSessionOnce() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        AtomicInteger closeCount = new AtomicInteger();
        EnhancedAuthProvider provider = new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "M";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return new EnhancedAuthSession() {
                    @Override
                    public AuthStep next(byte[] data) {
                        entered.countDown();
                        awaitQuietly(release);
                        return AuthStep.cont(new byte[]{1});
                    }

                    @Override
                    public void close() {
                        closeCount.incrementAndGet();
                        closed.countDown();
                    }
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
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> clearers = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Thread thread = new Thread(() -> {
                awaitQuietly(go);
                connection.clearEnhancedAuth();
            });
            thread.start();
            clearers.add(thread);
        }
        go.countDown();
        for (Thread thread : clearers) {
            thread.join(3_000);
        }
        release.countDown();

        assertTrue(closed.await(3, TimeUnit.SECONDS));
        channel.runPendingTasks();
        assertEquals(1, closeCount.get());
        assertNull(connection.getEnhancedAuthState());
        assertFalse(completion.success);
        assertFalse(completion.failure);
    }

    @Test
    void clientAuthCancelsWaitTimeout() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        EnhancedAuthProvider provider = new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "M";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> {
                    if (calls.incrementAndGet() == 1) {
                        return AuthStep.cont(new byte[]{1});
                    }
                    entered.countDown();
                    awaitQuietly(release);
                    return AuthStep.success(new byte[]{2});
                };
            }

            @Override
            public boolean requiresOffload() {
                return true;
            }
        };
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(1, 10), provider);

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        awaitAuth(channel);
        // 等待首轮超时调度完成后再投递客户端 AUTH
        awaitTimeoutScheduled(connection.getEnhancedAuthState());
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));
        assertTrue(entered.await(3, TimeUnit.SECONDS));

        // 客户端已回复 AUTH，旧计时器必须取消；Provider 执行期间不得超时
        channel.advanceTimeBy(2, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertFalse(completion.failure);
        assertNotNull(connection.getEnhancedAuthState());

        release.countDown();
        assertTrue(completion.await(3, TimeUnit.SECONDS));
        assertTrue(completion.success);
    }

    @Test
    void closeDuringWaitClearsStateAndClosesSession() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TrackingProvider provider = new TrackingProvider(AuthStep.cont(new byte[]{1}));
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10), provider);

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        readAuth(channel);
        EnhancedAuthState state = connection.getEnhancedAuthState();
        assertNotNull(state);

        connection.close();
        connection.clearEnhancedAuth();

        assertNull(connection.getEnhancedAuthState());
        assertEquals(1, provider.closeCount());
        assertNull(state.timeoutTask());
        assertFalse(channel.isActive());
        channel.advanceTimeBy(2, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertFalse(completion.failure);
    }

    @Test
    void connectProtocolErrorInvokesCompletionFailure82() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TrackingProvider provider = new TrackingProvider(AuthStep.cont(new byte[]{1}));
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10), provider);

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        readAuth(channel);
        EnhancedAuthState state = connection.getEnhancedAuthState();
        assertNotNull(state);

        coordinator.onAuth(connection, (byte) 0x00, MqttProperties.NO_PROPERTIES);

        assertTrue(completion.failure);
        assertEquals((byte) 0x82, completion.reasonCode);
        assertNull(connection.getEnhancedAuthState());
        assertEquals(1, provider.closeCount());
        assertNull(state.timeoutTask());
        assertTrue(channel.isActive());
        assertNull(channel.readOutbound());
    }

    @Test
    void disposeClearsEnhancedAuthStateAndClosesSessionOnce() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TrackingProvider provider = new TrackingProvider();
        EnhancedAuthState state = new EnhancedAuthState("M", provider, new TestCompletion(),
                EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT, "client", "user");
        state.session(provider.start(
                new EnhancedAuthContext("client", "user", "M", (byte) 5, false)));
        connection.setEnhancedAuthState(state);

        connection.getConnection().dispose();
        channel.runPendingTasks();

        assertNull(connection.getEnhancedAuthState());
        assertEquals(1, provider.closeCount());
    }

    @Test
    void nonEventLoopCloseDispatchesToEventLoop() throws Exception {
        TrackingProvider provider = new TrackingProvider();
        EnhancedAuthState state = stateWithSession(provider);
        List<Runnable> tasks = new ArrayList<>();
        EventLoop eventLoop = eventLoopProxy(false, tasks, false);

        closeEnhancedAuthOnLoop(state, eventLoop);

        assertEquals(0, provider.closeCount());
        assertEquals(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT, state.phase());
        assertEquals(1, tasks.size());
        tasks.get(0).run();
        assertEquals(1, provider.closeCount());
        assertEquals(EnhancedAuthState.Phase.CLOSED, state.phase());
    }

    @Test
    void rejectedEventLoopCloseFallsBackInline() throws Exception {
        TrackingProvider provider = new TrackingProvider();
        EnhancedAuthState state = stateWithSession(provider);
        EventLoop eventLoop = eventLoopProxy(false, new ArrayList<>(), true);

        closeEnhancedAuthOnLoop(state, eventLoop);

        assertEquals(1, provider.closeCount());
        assertEquals(EnhancedAuthState.Phase.CLOSED, state.phase());
    }

    @Test
    void conditionalClearDoesNotRemoveNewState() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TrackingProvider oldProvider = new TrackingProvider();
        TrackingProvider newProvider = new TrackingProvider();
        EnhancedAuthState oldState = stateWithSession(oldProvider);
        EnhancedAuthState newState = stateWithSession(newProvider);
        connection.setEnhancedAuthState(newState);

        assertFalse(connection.clearEnhancedAuth(oldState));
        assertSame(newState, connection.getEnhancedAuthState());
        assertEquals(0, oldProvider.closeCount());
        assertEquals(0, newProvider.closeCount());

        assertTrue(connection.clearEnhancedAuth(newState));
        assertNull(connection.getEnhancedAuthState());
        assertEquals(1, newProvider.closeCount());
    }

    @Test
    void reauthAuthWriteFailureRecordsOnlyFailedAndCloses() throws Exception {
        CountingMetrics metrics = new CountingMetrics();
        withMetrics(metrics, () -> {
            ToggleWritableChannel channel = new ToggleWritableChannel();
            MqttConnection connection = connection(channel);
            TestCompletion completion = new TestCompletion();
            TrackingProvider provider = new TrackingProvider(
                    AuthStep.success(new byte[]{1}), AuthStep.success(new byte[]{2}));
            EnhancedAuthCoordinator coordinator = coordinator(config(30, 10), provider);

            coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
            assertTrue(completion.success);
            assertEquals(1, metrics.enhancedAuthSucceeded);

            channel.writable = false;
            coordinator.startReauth(connection, null, new byte[0]);

            assertEquals(0, metrics.reauthSucceeded);
            assertEquals(1, metrics.reauthFailed);
            assertEquals(0, metrics.enhancedAuthFailed);
            assertFalse(channel.isActive());
            assertNull(connection.getEnhancedAuthState());
        });
    }

    @Test
    void reauthTimeoutRecordsTimeoutAndReauthFailed() throws Exception {
        CountingMetrics metrics = new CountingMetrics();
        withMetrics(metrics, () -> {
            EmbeddedChannel channel = new EmbeddedChannel();
            MqttConnection connection = connection(channel);
            TrackingProvider provider = new TrackingProvider(
                    AuthStep.success(new byte[]{1}), AuthStep.cont(new byte[]{2}));
            EnhancedAuthCoordinator coordinator = coordinator(config(1, 10), provider);
            TestCompletion completion = new TestCompletion();

            coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
            assertTrue(completion.success);
            coordinator.startReauth(connection, null, new byte[0]);
            readAuth(channel);
            awaitTimeoutScheduled(connection.getEnhancedAuthState());

            channel.advanceTimeBy(1, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();

            assertEquals(1, metrics.enhancedAuthTimeout);
            assertEquals(1, metrics.reauthFailed);
            assertEquals(0, metrics.reauthSucceeded);
            assertNull(connection.getEnhancedAuthState());
        });
    }

    @Test
    void reauthRoundExceedRecordsRoundExceededAndReauthFailed() throws Exception {
        CountingMetrics metrics = new CountingMetrics();
        withMetrics(metrics, () -> {
            EmbeddedChannel channel = new EmbeddedChannel();
            MqttConnection connection = connection(channel);
            TrackingProvider provider = new TrackingProvider(
                    AuthStep.success(new byte[]{1}), AuthStep.cont(new byte[]{2}),
                    AuthStep.cont(new byte[]{3}));
            EnhancedAuthCoordinator coordinator = coordinator(config(30, 1), provider);
            TestCompletion completion = new TestCompletion();

            coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
            assertTrue(completion.success);
            coordinator.startReauth(connection, null, new byte[0]);
            readAuth(channel);
            coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));

            assertEquals(1, metrics.enhancedAuthRoundExceeded);
            assertEquals(1, metrics.reauthFailed);
            assertEquals(0, metrics.reauthSucceeded);
            assertNull(connection.getEnhancedAuthState());
        });
    }

    @Test
    void startConnectReleasesResidualStateAndCancelsDelayClose() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = connection(channel);
        TrackingProvider oldProvider = new TrackingProvider();
        EnhancedAuthState old = new EnhancedAuthState("M", oldProvider, new TestCompletion(),
                EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT, "old", "old");
        old.session(oldProvider.start(
                new EnhancedAuthContext("old", "old", "M", (byte) 5, false)));
        connection.setEnhancedAuthState(old);
        connection.registryDelayTcpClose();
        assertNotNull(connection.getCloseDisposable());

        TrackingProvider provider = new TrackingProvider(AuthStep.cont(new byte[]{1}));
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10), provider);
        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);

        assertEquals(1, oldProvider.closeCount());
        assertTrue(connection.getCloseDisposable().isDisposed());
        assertNotNull(connection.getEnhancedAuthState());
    }

    @Test
    void reauthSuccessMetricsAreNotDoubleCounted() throws Exception {
        CountingMetrics metrics = new CountingMetrics();
        withMetrics(metrics, () -> {
            EmbeddedChannel channel = new EmbeddedChannel();
            MqttConnection connection = connection(channel);
            TestCompletion completion = new TestCompletion();
            TrackingProvider provider = new TrackingProvider(
                    AuthStep.success(new byte[]{1}), AuthStep.success(new byte[]{2}));
            EnhancedAuthCoordinator coordinator = coordinator(config(30, 10), provider);

            coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
            assertTrue(completion.success);
            assertEquals(1, metrics.enhancedAuthSucceeded);

            coordinator.startReauth(connection, null, new byte[0]);
            MqttMessage auth = readAuth(channel);
            assertEquals((byte) 0x00,
                    ((MqttReasonCodeAndPropertiesVariableHeader) auth.variableHeader()).reasonCode());
            assertEquals(1, metrics.reauthSucceeded);
            assertEquals(0, metrics.reauthFailed);
            assertEquals(1, metrics.enhancedAuthSucceeded);
        });
    }

    @Test
    void reauthFailureMetricsAreNotDoubleCounted() throws Exception {
        CountingMetrics metrics = new CountingMetrics();
        withMetrics(metrics, () -> {
            EmbeddedChannel channel = new EmbeddedChannel();
            MqttConnection connection = connection(channel);
            TestCompletion completion = new TestCompletion();
            TrackingProvider provider = new TrackingProvider(
                    AuthStep.success(new byte[]{1}), AuthStep.failure((byte) 0x87));
            EnhancedAuthCoordinator coordinator = coordinator(config(30, 10), provider);

            coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
            assertTrue(completion.success);
            assertEquals(1, metrics.enhancedAuthSucceeded);

            coordinator.startReauth(connection, null, new byte[0]);

            assertEquals(1, metrics.reauthFailed);
            assertEquals(0, metrics.reauthSucceeded);
            assertEquals(0, metrics.enhancedAuthFailed);
            assertNull(connection.getEnhancedAuthState());
            MqttMessage disconnect = channel.readOutbound();
            assertNotNull(disconnect);
            assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
        });
    }

    private static MqttMessage awaitAuth(EmbeddedChannel channel) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            MqttMessage message = channel.readOutbound();
            if (message != null) {
                assertEquals(MqttMessageType.AUTH, message.fixedHeader().messageType());
                return message;
            }
            Thread.sleep(10);
        }
        fail("expected AUTH outbound");
        return null;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void awaitTimeoutScheduled(EnhancedAuthState state) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            if (state != null && state.timeoutTask() != null) {
                return;
            }
            Thread.sleep(10);
        }
        fail("expected enhanced auth timeout scheduled");
    }

    private static EnhancedAuthState stateWithSession(TrackingProvider provider) {
        EnhancedAuthState state = new EnhancedAuthState("M", provider, new TestCompletion(),
                EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT, "client", "user");
        state.session(provider.start(
                new EnhancedAuthContext("client", "user", "M", (byte) 5, false)));
        return state;
    }

    private static void closeEnhancedAuthOnLoop(EnhancedAuthState state, EventLoop eventLoop)
            throws Exception {
        Method method = MqttConnection.class.getDeclaredMethod(
                "closeEnhancedAuthOnLoop", EnhancedAuthState.class, EventLoop.class);
        method.setAccessible(true);
        method.invoke(null, state, eventLoop);
    }

    private static EventLoop eventLoopProxy(boolean inEventLoop, List<Runnable> tasks,
                                            boolean rejectExecute) {
        InvocationHandler handler = (proxy, method, args) -> {
            switch (method.getName()) {
                case "inEventLoop":
                    return args == null || args.length == 0 ? inEventLoop : false;
                case "execute":
                    if (rejectExecute) {
                        throw new RejectedExecutionException("event loop terminated");
                    }
                    tasks.add((Runnable) args[0]);
                    return null;
                case "toString":
                    return "test-event-loop";
                case "hashCode":
                    return System.identityHashCode(proxy);
                case "equals":
                    return proxy == args[0];
                default:
                    throw new UnsupportedOperationException(method.getName());
            }
        };
        return (EventLoop) Proxy.newProxyInstance(EventLoop.class.getClassLoader(),
                new Class<?>[]{EventLoop.class}, handler);
    }

    private static void withMetrics(CountingMetrics metrics, MetricsTestBody body) throws Exception {
        Field field = MetricsManagerHolder.class.getDeclaredField("instance");
        field.setAccessible(true);
        Object previous = field.get(null);
        field.set(null, metrics);
        try {
            body.run();
        } finally {
            field.set(null, previous);
        }
    }

    @FunctionalInterface
    private interface MetricsTestBody {
        void run() throws Exception;
    }

    private static final class TrackingProvider implements EnhancedAuthProvider {
        private final Deque<AuthStep> steps = new ArrayDeque<>();
        private final AtomicInteger closeCount = new AtomicInteger();
        private final CountDownLatch closed = new CountDownLatch(1);

        private TrackingProvider(AuthStep... steps) {
            this.steps.addAll(List.of(steps));
        }

        @Override
        public String method() {
            return "M";
        }

        @Override
        public EnhancedAuthSession start(EnhancedAuthContext context) {
            return new EnhancedAuthSession() {
                @Override
                public AuthStep next(byte[] data) {
                    synchronized (steps) {
                        return steps.isEmpty()
                                ? AuthStep.failure((byte) 0x87) : steps.poll();
                    }
                }

                @Override
                public void close() {
                    closeCount.incrementAndGet();
                    closed.countDown();
                }
            };
        }

        private int closeCount() {
            return closeCount.get();
        }

        @SuppressWarnings("unused")
        private boolean awaitClosed(long timeout, TimeUnit unit) throws InterruptedException {
            return closed.await(timeout, unit);
        }
    }

    private static final class CountingMetrics extends NoopMetricsManager {
        private int enhancedAuthSucceeded;
        private int enhancedAuthFailed;
        private int enhancedAuthTimeout;
        private int enhancedAuthRoundExceeded;
        private int reauthSucceeded;
        private int reauthFailed;

        @Override
        public void recordEnhancedAuthSucceeded() {
            enhancedAuthSucceeded++;
        }

        @Override
        public void recordEnhancedAuthFailed() {
            enhancedAuthFailed++;
        }

        @Override
        public void recordEnhancedAuthTimeout() {
            enhancedAuthTimeout++;
        }

        @Override
        public void recordEnhancedAuthRoundExceeded() {
            enhancedAuthRoundExceeded++;
        }

        @Override
        public void recordReauthSucceeded() {
            reauthSucceeded++;
        }

        @Override
        public void recordReauthFailed() {
            reauthFailed++;
        }
    }

    private static final class ToggleWritableChannel extends EmbeddedChannel {
        private volatile boolean writable = true;

        @Override
        public boolean isWritable() {
            return writable;
        }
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
