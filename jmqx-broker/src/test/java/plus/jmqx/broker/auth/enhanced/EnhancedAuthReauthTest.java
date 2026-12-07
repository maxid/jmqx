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
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 连接后重认证（AUTH 0x19）行为测试。
 *
 * @author maxid
 * @since 2026/12/7
 */
class EnhancedAuthReauthTest {

    private static final String METHOD = "M";

    private record Fixture(EmbeddedChannel channel, MqttConnection connection,
                           EnhancedAuthCoordinator coordinator) {
    }

    private static Fixture connected(EnhancedAuthProvider provider) {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = MqttConnection.init(writeThrough(channel), null);
        connection.setEnhancedAuthState(new EnhancedAuthState(METHOD, provider,
                new NoopCompletion(), EnhancedAuthState.Phase.CONNECTED, "client", "user"));
        return new Fixture(channel, connection, coordinator(provider));
    }

    private static EnhancedAuthCoordinator coordinator(EnhancedAuthProvider provider) {
        MqttConfiguration config = new MqttConfiguration();
        config.setEnhancedAuthTimeoutSeconds(30L);
        config.setEnhancedAuthMaxRounds(10);
        return new EnhancedAuthCoordinator(new EnhancedAuthRegistry(List.of(provider)),
                new EnhancedAuthExecutor(config, 5), config);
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

    private static MqttMessage read(EmbeddedChannel channel) {
        MqttMessage message = channel.readOutbound();
        assertNotNull(message, "expected outbound message");
        return message;
    }

    private static MqttMessage readAuth(EmbeddedChannel channel) {
        MqttMessage message = read(channel);
        assertEquals(MqttMessageType.AUTH, message.fixedHeader().messageType());
        return message;
    }

    private static byte reason(MqttMessage message) {
        return ((MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader()).reasonCode();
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
    void reauthStartsNewSessionAndSucceedsWithAuthSuccess() {
        Fixture fixture = connected(new ScriptedProvider(
                AuthStep.cont("server-first".getBytes(StandardCharsets.UTF_8)),
                AuthStep.success("server-final".getBytes(StandardCharsets.UTF_8))));
        EmbeddedChannel channel = fixture.channel();
        MqttConnection connection = fixture.connection();
        EnhancedAuthCoordinator coordinator = fixture.coordinator();

        coordinator.onAuth(connection, (byte) 0x19, properties(METHOD, "client-first"));

        MqttMessage serverFirst = readAuth(channel);
        assertEquals((byte) 0x18, reason(serverFirst));
        assertEquals(METHOD, method(serverFirst));
        assertEquals("server-first", data(serverFirst));
        assertEquals(EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT,
                connection.getEnhancedAuthState().phase());

        coordinator.onAuth(connection, (byte) 0x18, properties(METHOD, "client-final"));

        MqttMessage serverFinal = readAuth(channel);
        assertEquals((byte) 0x00, reason(serverFinal));
        assertEquals(METHOD, method(serverFinal));
        assertEquals("server-final", data(serverFinal));
        assertEquals(EnhancedAuthState.Phase.CONNECTED,
                connection.getEnhancedAuthState().phase());
    }

    @Test
    void reauthFailureClosesWithNotAuthorized() {
        Fixture fixture = connected(new ScriptedProvider(
                AuthStep.failure(AuthStep.NOT_AUTHORIZED)));
        EmbeddedChannel channel = fixture.channel();
        MqttConnection connection = fixture.connection();

        fixture.coordinator().onAuth(connection, (byte) 0x19,
                properties(METHOD, "client-first"));

        MqttMessage disconnect = read(channel);
        assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
        assertEquals((byte) 0x87, reason(disconnect));
        assertNull(connection.getEnhancedAuthState());
        assertFalse(channel.isActive());
    }

    @Test
    void reauthMethodMismatchIsProtocolError() {
        Fixture fixture = connected(new ScriptedProvider(
                AuthStep.cont("server-first".getBytes(StandardCharsets.UTF_8))));
        EmbeddedChannel channel = fixture.channel();
        MqttConnection connection = fixture.connection();

        fixture.coordinator().onAuth(connection, (byte) 0x19,
                properties("SCRAM-SHA-256-PLUS", "client-first"));

        MqttMessage disconnect = read(channel);
        assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
        assertEquals((byte) 0x82, reason(disconnect));
        assertNull(connection.getEnhancedAuthState());
    }

    @Test
    void reauthNonAuthReasonCodeIsProtocolError() {
        Fixture fixture = connected(new ScriptedProvider(
                AuthStep.cont("server-first".getBytes(StandardCharsets.UTF_8))));
        EmbeddedChannel channel = fixture.channel();
        MqttConnection connection = fixture.connection();

        fixture.coordinator().onAuth(connection, (byte) 0x00, properties(METHOD, "client-first"));

        MqttMessage disconnect = read(channel);
        assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
        assertEquals((byte) 0x82, reason(disconnect));
        assertNull(connection.getEnhancedAuthState());
    }

    private static final class NoopCompletion implements EnhancedAuthCompletion {

        @Override
        public void success(byte[] finalData) {
        }

        @Override
        public void failure(byte reasonCode) {
        }
    }

    private static final class ScriptedProvider implements EnhancedAuthProvider {
        private final Deque<AuthStep> steps = new ArrayDeque<>();

        private ScriptedProvider(AuthStep... steps) {
            this.steps.addAll(List.of(steps));
        }

        @Override
        public String method() {
            return METHOD;
        }

        @Override
        public EnhancedAuthSession start(EnhancedAuthContext context) {
            return data -> steps.isEmpty() ? AuthStep.failure(AuthStep.NOT_AUTHORIZED) : steps.poll();
        }
    }
}
