package plus.jmqx.broker.mqtt.topic;

import plus.jmqx.broker.mqtt.util.TopicUtils;

/**
 * 主题过滤器匹配。
 *
 * <p>语义与 {@link TreeNode} 一致：{@code #} 只在其父节点仍有主题层级时命中，
 * 因此 {@code a/#} 匹配 {@code a/b} 但不匹配父级 {@code a}。共享集群路由使用本类；
 * 普通订阅与普通集群路由的既有 {@code matchFilter} 不改动。</p>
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
        return match(filterLevels, 0, topicLevels, 0);
    }

    private static boolean match(String[] filter, int filterIndex, String[] topic, int topicIndex) {
        if (filterIndex == filter.length) {
            return topicIndex == topic.length;
        }
        if (topicIndex == topic.length) {
            return false;
        }
        String level = filter[filterIndex];
        if ("#".equals(level)) {
            return topicIndex < topic.length;
        }
        if ("+".equals(level) || level.equals(topic[topicIndex])) {
            return match(filter, filterIndex + 1, topic, topicIndex + 1);
        }
        return false;
    }
}
