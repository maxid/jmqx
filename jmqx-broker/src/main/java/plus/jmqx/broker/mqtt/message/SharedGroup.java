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
     * 校验共享组字段。
     *
     * <p>复用 {@link SharedSubscriptionRegistry.SharedKey} 的入口校验，
     * 避免非法组进入下游投递路径。</p>
     *
     * @param shareName 共享组名
     * @param filter    基础主题过滤器
     */
    public SharedGroup {
        new SharedSubscriptionRegistry.SharedKey(shareName, filter);
    }

    /**
     * 转换为注册表键。
     *
     * @return 共享组键
     */
    public SharedSubscriptionRegistry.SharedKey key() {
        return new SharedSubscriptionRegistry.SharedKey(shareName, filter);
    }
}
