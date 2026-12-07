package plus.jmqx.broker.mqtt.context;

import io.netty.handler.codec.mqtt.MqttMessage;
import plus.jmqx.broker.acl.AclExecutor;
import plus.jmqx.broker.acl.AclManager;
import plus.jmqx.broker.auth.AuthExecutor;
import plus.jmqx.broker.auth.AuthManager;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthExecutor;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthRegistry;
import plus.jmqx.broker.cluster.ClusterRegistry;
import plus.jmqx.broker.config.Configuration;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.MessageDispatcher;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.SharedSubscriptionDispatcher;
import plus.jmqx.broker.mqtt.message.dispatch.PlatformDispatcher;
import plus.jmqx.broker.mqtt.registry.EventRegistry;
import plus.jmqx.broker.mqtt.registry.MessageRegistry;
import plus.jmqx.broker.mqtt.registry.SessionRegistry;
import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;
import plus.jmqx.broker.mqtt.registry.TopicRegistry;
import plus.jmqx.broker.mqtt.retry.TimeAckManager;
import plus.jmqx.broker.mqtt.session.SessionManager;

import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * 上下文
 *
 * @author maxid
 * @since 2025/4/9 11:55
 */
public interface ReceiveContext<C extends Configuration> extends BiConsumer<MqttSession, MessageWrapper<MqttMessage>> {

    /**
     * 获取配置信息
     *
     * @return {@link Configuration} 配置信息
     */
    C getConfiguration();

    /**
     * 确认机制管理器
     *
     * @return 确认机制管理器
     */
    TimeAckManager getTimeAckManager();

    /**
     * 集群注册中心
     *
     * @return 集群注册中心
     */
    ClusterRegistry getClusterRegistry();

    /**
     * 事件注册中心
     *
     * @return 事件注册中心
     */
    EventRegistry getEventRegistry();

    /**
     * 会话管理中心
     *
     * @return 会话管理中心
     */
    SessionRegistry getSessionRegistry();

    /**
     * MQTT 主题注册中心
     *
     * @return MQTT 主题注册中心
     */
    TopicRegistry getTopicRegistry();

    /**
     * 共享订阅注册表
     *
     * @return 共享订阅注册表
     */
    SharedSubscriptionRegistry getSharedSubscriptionRegistry();

    /**
     * 共享订阅分发器
     *
     * @return 共享订阅分发器
     */
    SharedSubscriptionDispatcher getSharedSubscriptionDispatcher();

    /**
     * MQTT 消息注册中心
     *
     * @return MQTT 消息注册中心
     */
    MessageRegistry getMessageRegistry();

    /**
     * 获取 MQTT 消息报文分发处理器
     *
     * @return 消息报文分发处理器
     */
    MessageDispatcher getMessageDispatcher();

    /**
     * MQTT 主题访问控制管理器
     *
     * @return MQTT 主题访问控制管理器
     */
    AclManager getAclManager();

    /**
     * MQTT 主题访问控制执行器
     *
     * @return ACL 执行器
     */
    AclExecutor getAclExecutor();

    /**
     * MQTT 连接认证管理器
     *
     * @return MQTT 连接认证管理器
     */
    AuthManager getAuthManager();

    /**
     * MQTT 连接认证执行器
     *
     * @return 鉴权执行器
     */
    AuthExecutor getAuthExecutor();

    /**
     * 增强认证 Provider 注册表
     *
     * @return 注册表
     */
    EnhancedAuthRegistry getEnhancedAuthRegistry();

    /**
     * 增强认证卸载执行器
     *
     * @return 执行器
     */
    EnhancedAuthExecutor getEnhancedAuthExecutor();

    /**
     * MQTT 生命周期分发
     *
     * @param consumer 订阅回调
     */
    void dispatch(Consumer<PlatformDispatcher> consumer);

    /**
     * 会话生命周期管理
     *
     * @return 会话管理器
     */
    default SessionManager getSessionManager() {
        return null;
    }

    /**
     * 关闭上下文资源
     */
    default void shutdown() {
    }

}
