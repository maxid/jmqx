package plus.jmqx.broker.mqtt.registry;

import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.Subscription;

import java.util.List;

/**
 * 共享订阅注册表。
 *
 * <p>按 {@code (shareName, baseFilter)} 分组；组内成员按轮询选路。成员不因会话离线而移除，
 * 选路时跳过非在线成员；会话销毁时调用 {@link #removeSession(MqttSession)} 清理。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface SharedSubscriptionRegistry {

    /**
     * 共享组键。
     *
     * @param shareName  共享组名
     * @param baseFilter 基础主题过滤器
     */
    record SharedKey(String shareName, String baseFilter) {

        /**
         * 校验共享组键。
         *
         * <p>空 baseFilter 会让 {@code TreeNode} 在拆分主题后越界，必须在入口拒绝，
         * 避免部分注册状态残留。</p>
         *
         * @param shareName  共享组名
         * @param baseFilter 基础主题过滤器
         */
        public SharedKey {
            if (shareName == null || shareName.isEmpty()) {
                throw new IllegalArgumentException("shareName must not be empty");
            }
            if (baseFilter == null || baseFilter.isEmpty()) {
                throw new IllegalArgumentException("baseFilter must not be empty");
            }
        }
    }

    /**
     * 选中的成员及其当前订阅。
     *
     * @param session      成员会话
     * @param subscription 会话索引中的当前订阅
     */
    record Selection(MqttSession session, Subscription subscription) {
    }

    /**
     * 注册成员。
     *
     * @param key     共享组键
     * @param session 成员会话
     */
    void register(SharedKey key, MqttSession session);

    /**
     * 移除成员。
     *
     * @param key     共享组键
     * @param session 成员会话
     */
    void unregister(SharedKey key, MqttSession session);

    /**
     * 移除会话的全部共享成员关系。
     *
     * @param session 会话
     */
    void removeSession(MqttSession session);

    /**
     * 返回匹配主题的共享组。
     *
     * @param topicName 实际主题
     * @return 共享组键列表
     */
    List<SharedKey> match(String topicName);

    /**
     * 组内轮询一个在线成员。
     *
     * @param key 共享组键
     * @return 选中成员；无可用成员返回 {@code null}
     */
    Selection select(SharedKey key);

    /**
     * 组内是否还有成员（含离线）。
     *
     * @param key 共享组键
     * @return 是否有成员
     */
    boolean hasMembers(SharedKey key);

    /**
     * 组内是否有在线成员。
     *
     * @param key 共享组键
     * @return 是否有在线成员
     */
    boolean hasOnlineMember(SharedKey key);

    /**
     * 共享组总数。
     *
     * @return 组数
     */
    int count();
}
