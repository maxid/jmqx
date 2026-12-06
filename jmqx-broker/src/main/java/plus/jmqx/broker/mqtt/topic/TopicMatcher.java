package plus.jmqx.broker.mqtt.topic;

import plus.jmqx.broker.mqtt.util.TopicUtils;

/**
 * 主题过滤器匹配。
 *
 * <p>语义与 {@link TreeNode} 一致：{@code #} 只在其父节点仍有主题层级时命中，
 * 因此 {@code a/#} 匹配 {@code a/b} 但不匹配父级 {@code a}。共享集群路由使用本类；
 * 普通订阅与普通集群路由的既有 {@code matchFilter} 不改动。</p>
 *
 * <p>调用方应保证 {@code filter} 已通过 {@link SharedTopicFilter#isValidFilter(String)}。
 * 本类不处理 MQTT {@code $} 命名空间隔离，该偏差与既有 {@link TreeNode} 一致，
 * 设计文档已将其列为非目标。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class TopicMatcher {

    private TopicMatcher() {
    }

    /**
     * 判断主题过滤器是否匹配主题。
     *
     * @param filter 主题过滤器
     * @param topic  实际主题
     * @return 是否匹配
     */
    public static boolean matches(String filter, String topic) {
        if (filter == null || topic == null) {
            return false;
        }
        String[] filterLevels = TopicUtils.splitTopic(filter);
        String[] topicLevels = TopicUtils.splitTopic(topic);
        if (filterLevels.length == 0 || topicLevels.length == 0) {
            return false;
        }
        return match(filterLevels, topicLevels);
    }

    /**
     * 逐层迭代匹配，避免深层层级触发递归栈溢出。
     *
     * @param filter 过滤器层级
     * @param topic  主题层级
     * @return 是否匹配
     */
    private static boolean match(String[] filter, String[] topic) {
        int filterIndex = 0;
        int topicIndex = 0;
        while (filterIndex < filter.length) {
            if (topicIndex == topic.length) {
                return false;
            }
            String level = filter[filterIndex];
            if ("#".equals(level)) {
                return filterIndex == filter.length - 1;
            }
            if (!"+".equals(level) && !level.equals(topic[topicIndex])) {
                return false;
            }
            filterIndex++;
            topicIndex++;
        }
        return topicIndex == topic.length;
    }
}
