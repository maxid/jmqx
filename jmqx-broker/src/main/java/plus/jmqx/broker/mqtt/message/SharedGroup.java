package plus.jmqx.broker.mqtt.message;

import plus.jmqx.broker.mqtt.registry.SharedSubscriptionRegistry;

/**
 * 集群共享发布目标组。
 *
 * @param shareName 共享组名
 * @param filter    基础主题过滤器
 * @author maxid
 * @since 2026/12/6
 */
public record SharedGroup(String shareName, String filter) {

    /**
     * 转换为注册表键。
     *
     * @return 共享组键
     */
    public SharedSubscriptionRegistry.SharedKey key() {
        return new SharedSubscriptionRegistry.SharedKey(shareName, filter);
    }
}
