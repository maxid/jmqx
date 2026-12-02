package plus.jmqx.broker.support;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectPayload;
import io.netty.handler.codec.mqtt.MqttConnectVariableHeader;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.resolver.NoopAddressResolverGroup;
import io.netty.util.ReferenceCounted;
import io.netty.util.ReferenceCountUtil;
import reactor.core.publisher.Flux;
import reactor.netty.Connection;
import reactor.netty.tcp.TcpClient;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Iterator;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Predicate;

/**
 * raw Netty MQTT 测试客户端
 *
 * @author maxid
 * @since 2026/12/2
 */
public final class RawMqttClient implements AutoCloseable {

    private final int port;
    private final ConcurrentLinkedQueue<MqttMessage> inbox = new ConcurrentLinkedQueue<>();
    private Connection connection;
    private int packetId = 1;

    public RawMqttClient(int port) {
        this.port = port;
    }

    public MqttConnAckMessage connect(MqttVersion version, String clientId, boolean cleanStart,
                                      long sessionExpirySeconds, WillSpec will) {
        this.connection = TcpClient.create()
                .resolver(NoopAddressResolverGroup.INSTANCE)
                .remoteAddress(() -> new InetSocketAddress("127.0.0.1", port))
                .connectNow(Duration.ofSeconds(5));
        ensureMqttPipeline();
        Flux<MqttMessage> inbound = connection.inbound().receiveObject()
                .ofType(MqttMessage.class).publish().autoConnect();
        inbound.subscribe(this::onInbound);

        MqttProperties properties = new MqttProperties();
        if (sessionExpirySeconds > 0) {
            properties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(),
                    (int) sessionExpirySeconds));
        }
        MqttProperties willProperties = new MqttProperties();
        if (will != null) {
            willProperties.add(new MqttProperties.IntegerProperty(
                    MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL.value(), (int) will.delaySeconds()));
            if (will.contentType() != null) {
                willProperties.add(new MqttProperties.StringProperty(
                        MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), will.contentType()));
            }
            if (will.userPropertyKey() != null) {
                willProperties.add(new MqttProperties.UserProperty(will.userPropertyKey(), will.userPropertyValue()));
            }
        }
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                version.protocolName(), version.protocolLevel(),
                false, false,
                will != null && will.retain(),
                will == null ? 0 : will.qos().value(),
                will != null, cleanStart, 60, properties);
        MqttConnectPayload payload = new MqttConnectPayload(
                clientId == null ? "" : clientId,
                willProperties,
                will == null ? null : will.topic(),
                will == null ? null : will.payload().getBytes(),
                null, null);
        MqttFixedHeader fixed = new MqttFixedHeader(
                MqttMessageType.CONNECT, false, MqttQoS.AT_MOST_ONCE, false, 10);
        writeAndFlush(new io.netty.handler.codec.mqtt.MqttConnectMessage(fixed, header, payload));
        MqttMessage ack = awaitMessage(msg -> msg instanceof MqttConnAckMessage, Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("CONNACK timeout");
        }
        return (MqttConnAckMessage) ack;
    }

    public void subscribe(String topic, MqttQoS qos) {
        MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
                .messageId(nextPacketId())
                .addSubscription(qos, topic)
                .build();
        writeAndFlush(subscribe);
        MqttSubAckMessage ack = (MqttSubAckMessage) awaitMessage(
                msg -> msg instanceof MqttSubAckMessage, Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("SUBACK timeout");
        }
    }

    public void publish(String topic, String payload, MqttQoS qos) {
        int messageId = qos == MqttQoS.AT_MOST_ONCE ? 0 : nextPacketId();
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, false, 0);
        MqttPublishVariableHeader header = new MqttPublishVariableHeader(topic, messageId);
        writeAndFlush(new MqttPublishMessage(fixed, header,
                Unpooled.wrappedBuffer(payload.getBytes())));
    }

    public MqttPublishMessage awaitPublish(Duration timeout) {
        MqttMessage message = awaitMessage(msg -> msg instanceof MqttPublishMessage, timeout);
        return (MqttPublishMessage) message;
    }

    public void disconnect(byte reasonCode) {
        writeAndFlush(MqttMessageBuilders.disconnect().reasonCode(reasonCode).build());
        close();
    }

    public void closeAbrupt() {
        if (connection != null && !connection.isDisposed()) {
            connection.disposeNow();
        }
    }

    @Override
    public void close() {
        if (connection != null && !connection.isDisposed()) {
            connection.disposeNow();
        }
    }

    private int nextPacketId() {
        return packetId++;
    }

    private void writeAndFlush(MqttMessage message) {
        connection.channel().writeAndFlush(message).syncUninterruptibly();
    }

    private void onInbound(MqttMessage message) {
        if (message instanceof MqttPublishMessage publish) {
            ByteBuf copy = publish.payload().copy();
            inbox.add(new MqttPublishMessage(publish.fixedHeader(), publish.variableHeader(), copy));
            ReferenceCountUtil.release(message);
        } else {
            inbox.add(message);
        }
    }

    private MqttMessage awaitMessage(Predicate<MqttMessage> predicate, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            for (Iterator<MqttMessage> it = inbox.iterator(); it.hasNext(); ) {
                MqttMessage message = it.next();
                if (predicate.test(message)) {
                    it.remove();
                    return message;
                }
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
        return null;
    }

    private void ensureMqttPipeline() {
        String bridge = "reactor.right.reactiveBridge";
        if (connection.channel().pipeline().get(bridge) != null) {
            if (connection.channel().pipeline().get(MqttEncoder.class) == null) {
                connection.channel().pipeline().addBefore(bridge, "mqttEncoder", MqttEncoder.INSTANCE);
            }
            if (connection.channel().pipeline().get(MqttDecoder.class) == null) {
                connection.channel().pipeline().addBefore(bridge, "mqttDecoder", new MqttDecoder(1024 * 1024));
            }
            addRetainHandler();
            return;
        }
        if (connection.channel().pipeline().get(MqttEncoder.class) == null) {
            connection.channel().pipeline().addFirst("mqttEncoder", MqttEncoder.INSTANCE);
        }
        if (connection.channel().pipeline().get(MqttDecoder.class) == null) {
            connection.channel().pipeline().addLast("mqttDecoder", new MqttDecoder(1024 * 1024));
        }
        addRetainHandler();
    }

    /**
     * 在解码器后保留 ByteBuf，避免 reactive bridge 自动释放导致测试读取失败
     */
    private void addRetainHandler() {
        if (connection.channel().pipeline().get("mqttRetainInbound") == null) {
            connection.channel().pipeline().addAfter("mqttDecoder", "mqttRetainInbound",
                    new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                            if (msg instanceof ReferenceCounted) {
                                ((ReferenceCounted) msg).retain();
                            }
                            ctx.fireChannelRead(msg);
                        }
                    });
        }
    }

    /**
     * Will 测试参数
     *
     * @param topic             主题
     * @param payload           负载
     * @param qos               QoS
     * @param retain            是否保留
     * @param delaySeconds      延迟秒数
     * @param contentType       Content Type
     * @param userPropertyKey   User Property key
     * @param userPropertyValue User Property value
     */
    public record WillSpec(String topic, String payload, MqttQoS qos, boolean retain,
                           long delaySeconds, String contentType,
                           String userPropertyKey, String userPropertyValue) {
    }
}
