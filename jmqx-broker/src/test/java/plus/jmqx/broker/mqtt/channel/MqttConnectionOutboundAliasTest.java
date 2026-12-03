package plus.jmqx.broker.mqtt.channel;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.PublishResult;
import plus.jmqx.broker.mqtt.session.ServerCapabilities;
import plus.jmqx.broker.mqtt.util.MessageUtils;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.NettyOutbound;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttConnectionOutboundAliasTest {

    private TimeAckManager ackManager;
    private Connection nettyConnection;
    private ToggleWritableChannel channel;
    private MqttConnection connection;
    private MqttSession session;

    @BeforeEach
    void setUp() {
        ackManager = new TimeAckManager(5, TimeUnit.SECONDS, 128);
        channel = new ToggleWritableChannel();
        nettyConnection = writeThrough(channel);
        connection = MqttConnection.init(nettyConnection, ackManager);
        session = connection.currentSession();
        session.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 16, null, true, false),
                0, 10, 4);
        session.configureOutbound(10, 10);
    }

    @AfterEach
    void tearDown() {
        ackManager.stop();
        nettyConnection.dispose();
        channel.finishAndReleaseAll();
    }

    @Test
    void outboundAliasIsAllocatedThenReusedWithEmptyTopic() {
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("out/one", 1, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage first = channel.readOutbound();
        try {
            assertEquals("out/one", first.variableHeader().topicName());
            assertEquals(1, aliasOf(first));
        } finally {
            MessageUtils.safeRelease(first);
        }

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("out/one", 2, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage second = channel.readOutbound();
        try {
            assertEquals("", second.variableHeader().topicName());
            assertEquals(1, aliasOf(second));
        } finally {
            MessageUtils.safeRelease(second);
        }
    }

    @Test
    void pinnedAliasIsNotEvictedUntilAck() {
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 16, null, true, false),
                0, 10, 1);

        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("pin/one", 9, MqttQoS.AT_LEAST_ONCE)));
        MqttPublishMessage first = channel.readOutbound();
        try {
            assertEquals("pin/one", first.variableHeader().topicName());
            assertEquals(1, aliasOf(first));
        } finally {
            MessageUtils.safeRelease(first);
        }

        // alias 1 被 QoS1 消息固定，新 topic 只能退化为完整 topic、不带 alias
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("pin/two", 10, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage second = channel.readOutbound();
        try {
            assertEquals("pin/two", second.variableHeader().topicName());
            assertNull(second.variableHeader().properties().getProperty(TOPIC_ALIAS.value()));
        } finally {
            MessageUtils.safeRelease(second);
        }

        session.onOutboundAck(9, connection);

        // 解除固定后 alias 1 可复用
        assertEquals(PublishResult.SUBMITTED, session.sendPublish(
                publish("pin/three", 11, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage third = channel.readOutbound();
        try {
            assertEquals("pin/three", third.variableHeader().topicName());
            assertEquals(1, aliasOf(third));
        } finally {
            MessageUtils.safeRelease(third);
        }
    }

    @Test
    void notSentRollsBackNewMappingAndPreservesOwnership() {
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 16, null, true, false),
                0, 10, 1);
        channel.writable = false;

        MqttPublishMessage first = publish("ns/one", 7, MqttQoS.AT_LEAST_ONCE);
        assertEquals(PublishResult.NOT_SENT, connection.sendPublish(first));
        // NOT_SENT 所有权仍在调用方，可安全转入待发队列
        assertEquals(1, first.refCnt());
        MessageUtils.safeRelease(first);

        channel.writable = true;
        assertEquals(PublishResult.SUBMITTED,
                connection.sendPublish(publish("ns/one", 8, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage outbound = channel.readOutbound();
        try {
            // 回滚后必须重新分配并发送完整 topic，不能复用客户端从未见过的空 topic + alias
            assertEquals("ns/one", outbound.variableHeader().topicName());
            assertEquals(1, aliasOf(outbound));
        } finally {
            MessageUtils.safeRelease(outbound);
        }
    }

    @Test
    void tooLargeRollsBackNewMappingAndDoesNotReuseStaleAlias() {
        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 16, null, true, false),
                10, 10, 1);

        MqttPublishMessage tooLarge = publish("tl/one", 1, MqttQoS.AT_MOST_ONCE);
        assertEquals(PublishResult.TOO_LARGE, connection.sendPublish(tooLarge));
        assertEquals(0, tooLarge.refCnt());

        connection.configureFlowControl(new ServerCapabilities(1024, 10, 2, 16, null, true, false),
                1024, 10, 1);
        assertEquals(PublishResult.SUBMITTED,
                connection.sendPublish(publish("tl/one", 2, MqttQoS.AT_MOST_ONCE)));
        MqttPublishMessage outbound = channel.readOutbound();
        try {
            assertEquals("tl/one", outbound.variableHeader().topicName());
            assertEquals(1, aliasOf(outbound));
        } finally {
            MessageUtils.safeRelease(outbound);
        }
    }

    @Test
    void aliasApplicationAndFirstWriteAreSerialized() throws Exception {
        EmbeddedChannel blockingChannel = new EmbeddedChannel();
        CountDownLatch firstWriteStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstWrite = new CountDownLatch(1);
        CountDownLatch secondWrite = new CountDownLatch(1);
        AtomicInteger writeCount = new AtomicInteger();
        List<MqttPublishMessage> written = Collections.synchronizedList(new ArrayList<>());

        Consumer<Object> beforeWrite = message -> {
            written.add((MqttPublishMessage) message);
            if (writeCount.incrementAndGet() == 1) {
                firstWriteStarted.countDown();
                awaitQuietly(releaseFirstWrite);
            } else {
                secondWrite.countDown();
            }
        };
        Connection blockingConnection = writeThrough(blockingChannel, beforeWrite);
        TimeAckManager manager = new TimeAckManager(5, TimeUnit.SECONDS, 128);
        try {
            MqttConnection concurrencyConnection = MqttConnection.init(blockingConnection, manager);
            MqttSession concurrencySession = concurrencyConnection.currentSession();
            concurrencySession.setProtocolVersion(MqttVersion.MQTT_5.protocolLevel());
            concurrencyConnection.configureFlowControl(
                    new ServerCapabilities(1024, 10, 2, 16, null, true, false), 0, 10, 1);
            concurrencySession.configureOutbound(10, 10);

            AtomicReference<PublishResult> firstResult = new AtomicReference<>();
            Thread t1 = new Thread(() -> firstResult.set(concurrencySession.sendPublish(
                    publish("race/one", 1, MqttQoS.AT_MOST_ONCE))));
            t1.start();
            assertTrue(firstWriteStarted.await(2, TimeUnit.SECONDS));

            CountDownLatch t2Attempted = new CountDownLatch(1);
            AtomicReference<PublishResult> secondResult = new AtomicReference<>();
            Thread t2 = new Thread(() -> {
                t2Attempted.countDown();
                secondResult.set(concurrencySession.sendPublish(
                        publish("race/two", 2, MqttQoS.AT_MOST_ONCE)));
            });
            t2.start();
            assertTrue(t2Attempted.await(2, TimeUnit.SECONDS));
            // T1 首帧写入期间持有别名锁，T2 必须阻塞，不得先写出 Y 或重绑 alias 1
            assertFalse(secondWrite.await(250, TimeUnit.MILLISECONDS));
            assertEquals(1, written.size());

            releaseFirstWrite.countDown();
            t1.join(2000);
            t2.join(2000);
            assertFalse(t1.isAlive());
            assertFalse(t2.isAlive());
            assertEquals(PublishResult.SUBMITTED, firstResult.get());
            assertEquals(PublishResult.SUBMITTED, secondResult.get());

            assertEquals(2, written.size());
            assertEquals("race/one", written.get(0).variableHeader().topicName());
            assertEquals(1, aliasOf(written.get(0)));
            assertEquals("race/two", written.get(1).variableHeader().topicName());
            assertEquals(1, aliasOf(written.get(1)));
        } finally {
            releaseFirstWrite.countDown();
            manager.stop();
            // 由 finishAndReleaseAll 统一释放仍留在出站队列中的 X/Y
            blockingChannel.finishAndReleaseAll();
        }
    }

    /**
     * 构造一个可写穿到 {@link EmbeddedChannel} 的连接。
     * <p>
     * reactor-netty 的 {@code Connection.from(EmbeddedChannel)} 返回的 SimpleConnection
     * 其 outbound 为 unavailableOutbound，无法观察到实际写入，因此测试中显式桥接。
     *
     * @param channel 嵌入通道
     * @return 可写连接
     */
    private static Connection writeThrough(EmbeddedChannel channel) {
        return writeThrough(channel, message -> {
        });
    }

    private static Connection writeThrough(EmbeddedChannel channel, Consumer<Object> beforeWrite) {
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
                        Mono.from(dataStream).subscribe(message -> {
                            beforeWrite.accept(message);
                            channel.writeAndFlush(message);
                        });
                        return this;
                    }

                    @Override
                    public NettyOutbound sendObject(Object message) {
                        beforeWrite.accept(message);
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
                        withConnection.accept(writeThrough(channel, beforeWrite));
                        return this;
                    }
                };
            }
        };
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static int aliasOf(MqttPublishMessage message) {
        return ((MqttProperties.IntegerProperty) message.variableHeader().properties()
                .getProperty(TOPIC_ALIAS.value())).value();
    }

    private static MqttPublishMessage publish(String topic, int packetId, MqttQoS qos) {
        return new MqttPublishMessage(
                new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, false, 0),
                new MqttPublishVariableHeader(topic, packetId, MqttProperties.NO_PROPERTIES),
                Unpooled.wrappedBuffer(new byte[]{1}));
    }

    /**
     * 可切换可写性的嵌入通道，用于模拟背压/不可写状态
     */
    private static final class ToggleWritableChannel extends EmbeddedChannel {

        private volatile boolean writable = true;

        @Override
        public boolean isWritable() {
            return writable;
        }
    }
}
