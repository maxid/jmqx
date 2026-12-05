package plus.jmqx.broker.mqtt.message.interceptor;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import plus.jmqx.broker.mqtt.message.MessageDispatcher;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.spi.DynamicLoader;
import reactor.netty.ReactorNetty;

import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 消息代理
 *
 * @author maxid
 * @since 2025/4/16 17:27
 */
public class MessageProxy {

    private final List<Interceptor> interceptors = DynamicLoader.findAll(Interceptor.class)
            .sorted(Comparator.comparing(Interceptor::sort))
            .collect(Collectors.toList());

    /**
     * 对消息分发器进行代理包装，形成拦截器链
     *
     * @param adapter 消息分发器
     * @return 代理后的消息分发器
     */
    public MessageDispatcher proxy(MessageDispatcher adapter) {
        for (Interceptor interceptor : interceptors) {
            adapter = interceptor.proxy(adapter);
        }
        return new HeadIntercept().proxy(adapter);
    }

    static class HeadIntercept implements Interceptor {

        @Override
        @SuppressWarnings("unchecked")
        public Object intercept(Invocation invocation) {
            MessageWrapper<MqttMessage> wrapper = (MessageWrapper<MqttMessage>) invocation.getArgs()[1];
            MqttMessage message = wrapper.getMessage();
            try {
                if (message instanceof MqttPublishMessage publishMessage) {
                    publishMessage.retain();
                }
                return invocation.proceed();
            } finally {
                if (wrapper.getClustered()) {
                    ReactorNetty.safeRelease(message.payload());
                }
            }
        }

        @Override
        public int sort() {
            return 0;
        }
    }

}
