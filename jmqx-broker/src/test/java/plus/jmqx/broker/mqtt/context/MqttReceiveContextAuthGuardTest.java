package plus.jmqx.broker.mqtt.context;

import io.netty.handler.codec.mqtt.MqttMessageType;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthCompletion;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthState;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttReceiveContextAuthGuardTest {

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

    @Test
    void blocksNonAuthWhileWaitingForClient() {
        assertTrue(MqttReceiveContext.enhancedAuthBlocks(
                state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT), MqttMessageType.SUBSCRIBE));
        assertTrue(MqttReceiveContext.enhancedAuthBlocks(
                state(EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT), MqttMessageType.PUBLISH));
        assertFalse(MqttReceiveContext.enhancedAuthBlocks(
                state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT), MqttMessageType.AUTH));
        assertFalse(MqttReceiveContext.enhancedAuthBlocks(
                state(EnhancedAuthState.Phase.CONNECTED), MqttMessageType.SUBSCRIBE));
        assertFalse(MqttReceiveContext.enhancedAuthBlocks(null, MqttMessageType.SUBSCRIBE));
    }

    @Test
    void allowsAuthThroughInitSessionEvenWithoutState() {
        assertTrue(MqttReceiveContext.enhancedAuthAllowsAuth(
                state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT), MqttMessageType.AUTH));
        assertTrue(MqttReceiveContext.enhancedAuthAllowsAuth(null, MqttMessageType.AUTH));
        assertFalse(MqttReceiveContext.enhancedAuthAllowsAuth(
                state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT), MqttMessageType.CONNECT));
    }
}
