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
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttUnsubAckMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.resolver.NoopAddressResolverGroup;
import io.netty.util.ReferenceCounted;
import io.netty.util.ReferenceCountUtil;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import reactor.core.publisher.Flux;
import reactor.netty.Connection;
import reactor.netty.tcp.TcpClient;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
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
        return connect(version, clientId, null, cleanStart, sessionExpirySeconds, will);
    }

    public MqttConnAckMessage connect(MqttVersion version, String clientId, String username,
                                      boolean cleanStart, long sessionExpirySeconds, WillSpec will) {
        open();
        sendConnect(version, clientId, username, cleanStart, sessionExpirySeconds, will);
        MqttConnAckMessage ack = awaitConnAck(Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("CONNACK timeout");
        }
        return ack;
    }

    public MqttConnAckMessage connect(MqttVersion version, String clientId, boolean cleanStart,
                                      long sessionExpirySeconds, WillSpec will,
                                      MqttProperties clientProperties) {
        open();
        sendConnect(version, clientId, null, cleanStart, sessionExpirySeconds, will, clientProperties);
        MqttConnAckMessage ack = awaitConnAck(Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("CONNACK timeout");
        }
        return ack;
    }

    /**
     * 建立 TCP 连接并挂载 MQTT 编解码管线，不发送 CONNECT
     */
    public void open() {
        resetConnection();
        this.connection = TcpClient.create()
                .resolver(NoopAddressResolverGroup.INSTANCE)
                .remoteAddress(() -> new InetSocketAddress("127.0.0.1", port))
                .connectNow(Duration.ofSeconds(5));
        ensureMqttPipeline();
        Flux<MqttMessage> inbound = connection.inbound().receiveObject()
                .ofType(MqttMessage.class).publish().autoConnect();
        inbound.subscribe(this::onInbound,
                err -> System.err.println("raw client inbound error: " + err));
    }

    /**
     * 在已打开的连接上发送 CONNECT 报文，不等待 CONNACK
     */
    public void sendConnect(MqttVersion version, String clientId, String username, boolean cleanStart,
                            long sessionExpirySeconds, WillSpec will) {
        sendConnect(version, clientId, username, cleanStart, sessionExpirySeconds, will, null);
    }

    public void sendConnect(MqttVersion version, String clientId, String username, boolean cleanStart,
                            long sessionExpirySeconds, WillSpec will, MqttProperties clientProperties) {
        MqttProperties properties = new MqttProperties();
        if (clientProperties != null) {
            for (MqttProperties.MqttProperty<?> property : clientProperties.listAll()) {
                properties.add(property);
            }
        }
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
                username != null, false,
                will != null && will.retain(),
                will == null ? 0 : will.qos().value(),
                will != null, cleanStart, 60, properties);
        MqttConnectPayload payload = new MqttConnectPayload(
                clientId == null ? "" : clientId,
                willProperties,
                will == null ? null : will.topic(),
                will == null ? null : will.payload().getBytes(StandardCharsets.UTF_8),
                username, null);
        MqttFixedHeader fixed = new MqttFixedHeader(
                MqttMessageType.CONNECT, false, MqttQoS.AT_MOST_ONCE, false, 10);
        writeAndFlush(new io.netty.handler.codec.mqtt.MqttConnectMessage(fixed, header, payload));
    }

    /**
     * 等待 CONNACK
     *
     * @param timeout 等待上限
     * @return CONNACK；超时返回 {@code null}，由调用方决定是否抛异常
     */
    public MqttConnAckMessage awaitConnAck(Duration timeout) {
        return (MqttConnAckMessage) awaitMessage(msg -> msg instanceof MqttConnAckMessage, timeout);
    }

    /**
     * 发送 AUTH 报文。
     *
     * @param reasonCode 原因码
     * @param properties 属性
     */
    public void sendAuth(byte reasonCode, MqttProperties properties) {
        writeAndFlush(MqttMessageBuilders.auth()
                .reasonCode(reasonCode)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build());
    }

    /**
     * 等待 AUTH 报文。
     *
     * @param timeout 超时
     * @return AUTH；超时返回 null
     */
    public MqttMessage awaitAuth(Duration timeout) {
        return awaitMessage(msg -> msg.fixedHeader().messageType() == MqttMessageType.AUTH, timeout);
    }

    public void ping() {
        writeAndFlush(MqttMessageBuilder.pingMessage());
        if (awaitMessage(msg -> msg.fixedHeader().messageType() == MqttMessageType.PINGRESP,
                Duration.ofSeconds(5)) == null) {
            throw new IllegalStateException("PINGRESP timeout");
        }
    }

    public void subscribe(String topic, MqttQoS qos) {
        subscribeAndAwait(topic, qos);
    }

    public MqttSubAckMessage subscribeAndAwait(String topic, MqttQoS qos) {
        int messageId = nextPacketId();
        MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
                .messageId(messageId)
                .addSubscription(qos, topic)
                .build();
        writeAndFlush(subscribe);
        return awaitSubAck(topic, messageId);
    }

    public MqttSubAckMessage subscribeAndAwait(String topic, MqttSubscriptionOption option,
                                               MqttProperties properties) {
        int messageId = nextPacketId();
        MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
                .messageId(messageId)
                .addSubscription(topic, option)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
        writeAndFlush(subscribe);
        return awaitSubAck(topic, messageId);
    }

    /**
     * 发送 SUBSCRIBE 但不等待 SUBACK。
     *
     * @param topic      主题过滤器
     * @param option     订阅选项
     * @param properties 订阅属性
     * @return 报文标识
     */
    public int sendSubscribe(String topic, MqttSubscriptionOption option, MqttProperties properties) {
        int messageId = nextPacketId();
        MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
                .messageId(messageId)
                .addSubscription(topic, option)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
        writeAndFlush(subscribe);
        return messageId;
    }

    /**
     * 订阅并返回原始 SUBACK，不把拒绝码当作异常。
     *
     * @param topic      主题过滤器
     * @param option     订阅选项
     * @param properties 订阅属性
     * @return SUBACK
     */
    public MqttSubAckMessage subscribeAndAwaitRaw(String topic, MqttSubscriptionOption option,
                                                  MqttProperties properties) {
        int messageId = sendSubscribe(topic, option, properties);
        MqttSubAckMessage ack = (MqttSubAckMessage) awaitMessage(
                msg -> msg instanceof MqttSubAckMessage
                        && ((MqttSubAckMessage) msg).variableHeader().messageId() == messageId,
                Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("SUBACK timeout: " + topic);
        }
        return ack;
    }

    private MqttSubAckMessage awaitSubAck(String topic, int messageId) {
        MqttSubAckMessage ack = (MqttSubAckMessage) awaitMessage(
                msg -> msg instanceof MqttSubAckMessage
                        && ((MqttSubAckMessage) msg).variableHeader().messageId() == messageId,
                Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("SUBACK timeout: " + topic);
        }
        if (ack.payload().grantedQoSLevels().size() != 1) {
            throw new IllegalStateException("SUBACK granted count mismatch for " + topic);
        }
        for (Integer granted : ack.payload().grantedQoSLevels()) {
            if (granted == null || granted >= 0x80) {
                throw new IllegalStateException("SUBACK failed for " + topic + ": " + granted);
            }
        }
        return ack;
    }

    public int publish(String topic, String payload, MqttQoS qos) {
        return publish(topic, payload.getBytes(StandardCharsets.UTF_8), qos, MqttProperties.NO_PROPERTIES);
    }

    public int publish(String topic, byte[] payload, MqttQoS qos, MqttProperties properties) {
        return publish(topic, payload, qos, properties, false);
    }

    public int publish(String topic, byte[] payload, MqttQoS qos, MqttProperties properties, boolean retain) {
        int messageId = qos == MqttQoS.AT_MOST_ONCE ? 0 : nextPacketId();
        MqttFixedHeader fixed = new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, retain, 0);
        MqttPublishVariableHeader header = new MqttPublishVariableHeader(topic, messageId, properties);
        writeAndFlush(new MqttPublishMessage(fixed, header, Unpooled.wrappedBuffer(payload)));
        return messageId;
    }

    /**
     * 发布 QoS1 消息并等待对应的 PUBACK
     *
     * @param topic   主题
     * @param payload 负载
     * @param qos     QoS，仅 QoS1 语义下等待 PUBACK
     * @return 报文标识
     */
    public int publishAndAwaitAck(String topic, String payload, MqttQoS qos) {
        int messageId = publish(topic, payload, qos);
        awaitPubAck(messageId);
        return messageId;
    }

    /**
     * 发布并等待 PUBACK（带属性）
     * <p>
     * 仅适用于 QoS1：该方法会等待 PUBACK。QoS0 不产生 PUBACK，调用会超时。
     *
     * @param topic      主题
     * @param payload    负载
     * @param qos        QoS
     * @param properties 属性
     * @return 报文标识
     */
    public int publishAndAwaitAck(String topic, String payload, MqttQoS qos,
                                  MqttProperties properties) {
        int messageId = publish(topic, payload.getBytes(StandardCharsets.UTF_8), qos, properties);
        awaitPubAck(messageId);
        return messageId;
    }

    /**
     * 发送 UNSUBSCRIBE 并等待 UNSUBACK
     *
     * @param messageId 报文标识
     * @param topics    主题过滤器
     * @return UNSUBACK
     */
    public MqttUnsubAckMessage unsubscribeAndAwait(int messageId, String... topics) {
        MqttMessageBuilders.UnsubscribeBuilder builder = MqttMessageBuilders.unsubscribe()
                .messageId(messageId);
        for (String topic : topics) {
            builder.addTopicFilter(topic);
        }
        writeAndFlush(builder.build());
        MqttUnsubAckMessage ack = (MqttUnsubAckMessage) awaitMessage(
                msg -> msg instanceof MqttUnsubAckMessage
                        && ((MqttUnsubAckMessage) msg).variableHeader().messageId() == messageId,
                Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("UNSUBACK timeout: " + messageId);
        }
        return ack;
    }

    /**
     * 发布 QoS2 消息并完成 PUBREC → PUBREL → PUBCOMP 握手
     *
     * @param topic   主题
     * @param payload 负载
     * @return 报文标识
     */
    public int publishQos2AndAwaitComplete(String topic, String payload) {
        int messageId = publish(topic, payload.getBytes(StandardCharsets.UTF_8),
                MqttQoS.EXACTLY_ONCE, MqttProperties.NO_PROPERTIES);
        MqttMessage pubRec = awaitMessage(msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBREC
                        && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == messageId,
                Duration.ofSeconds(5));
        if (pubRec == null) {
            throw new IllegalStateException("PUBREC timeout: " + messageId);
        }
        assertAckSuccess(pubRec, "PUBREC", messageId);
        MqttMessage pubRel = new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(messageId));
        writeAndFlush(pubRel);
        MqttMessage pubComp = awaitMessage(msg -> msg.fixedHeader().messageType() == MqttMessageType.PUBCOMP
                        && ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId() == messageId,
                Duration.ofSeconds(5));
        if (pubComp == null) {
            throw new IllegalStateException("PUBCOMP timeout: " + messageId);
        }
        assertAckSuccess(pubComp, "PUBCOMP", messageId);
        return messageId;
    }

    private static void assertAckSuccess(MqttMessage ack, String type, int messageId) {
        if (ack.variableHeader() instanceof MqttPubReplyMessageVariableHeader reply) {
            int reason = reply.reasonCode() & 0xFF;
            if (reason >= 0x80) {
                throw new IllegalStateException(type + " failed: messageId=" + messageId + ", reason=" + reason);
            }
        }
    }

    public void awaitPubAck(int messageId) {
        MqttMessage ack = awaitMessage(msg -> msg instanceof MqttPubAckMessage
                        && ((MqttPubAckMessage) msg).variableHeader().messageId() == messageId,
                Duration.ofSeconds(5));
        if (ack == null) {
            throw new IllegalStateException("PUBACK timeout: " + messageId);
        }
        assertAckSuccess(ack, "PUBACK", messageId);
    }

    public MqttPublishMessage awaitPublish(Duration timeout) {
        MqttMessage message = awaitMessage(msg -> msg instanceof MqttPublishMessage, timeout);
        return (MqttPublishMessage) message;
    }

    public MqttPublishMessage awaitPublish(String topic, Duration timeout) {
        MqttMessage message = awaitMessage(msg -> msg instanceof MqttPublishMessage
                        && topic.equals(((MqttPublishMessage) msg).variableHeader().topicName()),
                timeout);
        return (MqttPublishMessage) message;
    }

    public MqttPublishMessage awaitPublishPayload(String payload, Duration timeout) {
        return (MqttPublishMessage) awaitMessage(
                msg -> msg instanceof MqttPublishMessage publish
                        && payload.equals(new String(readBytes(publish), StandardCharsets.UTF_8)),
                timeout);
    }

    private static byte[] readBytes(MqttPublishMessage message) {
        byte[] bytes = new byte[message.payload().readableBytes()];
        message.payload().getBytes(message.payload().readerIndex(), bytes);
        return bytes;
    }

    public void write(MqttMessage message) {
        writeAndFlush(message);
    }

    public void disconnect(byte reasonCode) {
        if (connection != null && !connection.isDisposed()) {
            writeAndFlush(MqttMessageBuilders.disconnect().reasonCode(reasonCode).build());
        }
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
        clearInbox();
    }

    private int nextPacketId() {
        return packetId++;
    }

    private void resetConnection() {
        if (connection != null && !connection.isDisposed()) {
            connection.disposeNow();
        }
        connection = null;
        clearInbox();
        packetId = 1;
    }

    private void clearInbox() {
        MqttMessage message;
        while ((message = inbox.poll()) != null) {
            releaseIfPublish(message);
        }
    }

    private static void releaseIfPublish(MqttMessage message) {
        if (message instanceof MqttPublishMessage) {
            ReferenceCountUtil.release(message);
        }
    }

    private void writeAndFlush(MqttMessage message) {
        Objects.requireNonNull(connection, "open() not called");
        var future = connection.channel().writeAndFlush(message);
        if (!future.awaitUninterruptibly(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("write timeout: " + message.fixedHeader().messageType());
        }
        if (!future.isSuccess()) {
            throw new IllegalStateException("write failed: " + message.fixedHeader().messageType(),
                    future.cause());
        }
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

    public MqttMessage awaitMessage(Predicate<MqttMessage> predicate, Duration timeout) {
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
