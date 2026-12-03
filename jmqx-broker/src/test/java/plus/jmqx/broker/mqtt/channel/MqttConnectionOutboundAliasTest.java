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

import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.TOPIC_ALIAS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class MqttConnectionOutboundAliasTest {

    private TimeAckManager ackManager;
    private Connection nettyConnection;
    private EmbeddedChannel channel;
    private MqttConnection connection;
    private MqttSession session;

    @BeforeEach
    void setUp() {
        ackManager = new TimeAckManager(5, TimeUnit.SECONDS, 128);
        channel = new EmbeddedChannel();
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
                        Mono.from(dataStream).subscribe(message -> channel.writeAndFlush(message));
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
}
