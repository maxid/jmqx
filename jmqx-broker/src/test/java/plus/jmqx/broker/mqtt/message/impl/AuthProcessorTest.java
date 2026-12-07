package plus.jmqx.broker.mqtt.message.impl;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthCompletion;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthState;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import reactor.netty.Connection;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AuthProcessorTest {

    private static EnhancedAuthProvider provider() {
        return new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "M";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.cont(new byte[0]);
            }
        };
    }

    private static EnhancedAuthState state(EnhancedAuthState.Phase phase) {
        return new EnhancedAuthState("M", provider(), new EnhancedAuthCompletion() {
            @Override
            public void success(byte[] finalData) {
            }

            @Override
            public void failure(byte reasonCode) {
            }
        }, phase, "client", "user");
    }

    private static MqttReasonCodeAndPropertiesVariableHeader header(byte reasonCode) {
        return new MqttReasonCodeAndPropertiesVariableHeader(reasonCode, new MqttProperties());
    }

    @Test
    void rejectsWhenNoEnhancedState() {
        MqttConnection connection = MqttConnection.init(Connection.from(new EmbeddedChannel()), null);
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x18)));
    }

    @Test
    void rejectsNullConnection() {
        assertTrue(AuthProcessor.shouldRejectHeader(null, header((byte) 0x18)));
    }

    @Test
    void rejectsReauthDuringConnectWait() {
        MqttConnection connection = MqttConnection.init(Connection.from(new EmbeddedChannel()), null);
        connection.setEnhancedAuthState(state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT));
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x19)));
        assertFalse(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x18)));
    }

    @Test
    void rejectsContinueAfterConnected() {
        MqttConnection connection = MqttConnection.init(Connection.from(new EmbeddedChannel()), null);
        connection.setEnhancedAuthState(state(EnhancedAuthState.Phase.CONNECTED));
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x18)));
        assertFalse(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x19)));
    }

    @Test
    void rejectsUnknownReasonCode() {
        MqttConnection connection = MqttConnection.init(Connection.from(new EmbeddedChannel()), null);
        connection.setEnhancedAuthState(state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT));
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x00)));
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x87)));
    }
}
