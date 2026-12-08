package plus.jmqx.broker.mqtt.topic;

import plus.jmqx.broker.mqtt.util.TopicUtils;

/**
 * 主题过滤器匹配。
 *
 * <p>语义与 {@link TreeNode} 一致：{@code #} 匹配父级及其后代层级，
 * 以通配符开头的过滤器不匹配以 {@code $} 开头的主题。</p>
 *
 * <p>调用方应保证 {@code filter} 已通过 {@link SharedTopicFilter#isValidFilter(String)}。</p>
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
        if (!filter.isEmpty() && !topic.isEmpty()
                && (filter.charAt(0) == '#' || filter.charAt(0) == '+') && topic.charAt(0) == '$') {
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
            String level = filter[filterIndex];
            if ("#".equals(level)) {
                return filterIndex == filter.length - 1;
            }
            if (topicIndex == topic.length) {
                return false;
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
