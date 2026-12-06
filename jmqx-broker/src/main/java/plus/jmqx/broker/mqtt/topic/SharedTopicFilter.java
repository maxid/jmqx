package plus.jmqx.broker.mqtt.topic;

import plus.jmqx.broker.mqtt.util.TopicUtils;

/**
 * MQTT 5 共享订阅过滤器解析。
 *
 * <p>只有以 {@code $share/} 开头的过滤器进入共享解析；ShareName 不得为空且不得包含
 * {@code /}、{@code +}、{@code #}；baseFilter 不得为空、不得嵌套共享订阅，并按 MQTT
 * 通配符规则校验。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class SharedTopicFilter {

    public static final String PREFIX = "$share/";

    private SharedTopicFilter() {
    }

    /**
     * 共享过滤器判定结果。
     */
    public enum Status {
        /**
         * 普通主题过滤器。
         */
        NOT_SHARED,
        /**
         * 合法共享过滤器。
         */
        SHARED,
        /**
         * 结构或语法非法的共享过滤器。
         */
        INVALID
    }

    /**
     * 解析结果。
     *
     * @param shareName  共享组名
     * @param baseFilter 基础主题过滤器
     */
    public record Parsed(String shareName, String baseFilter) {
    }

    /**
     * 判断过滤器状态。
     *
     * @param filter 主题过滤器
     * @return 状态
     */
    public static Status status(String filter) {
        if (filter == null || !filter.startsWith(PREFIX)) {
            return Status.NOT_SHARED;
        }
        return parse(filter) == null ? Status.INVALID : Status.SHARED;
    }

    /**
     * 解析共享过滤器。
     *
     * @param filter 主题过滤器
     * @return 解析结果；非共享或非法时返回 {@code null}
     */
    public static Parsed parse(String filter) {
        if (filter == null || !filter.startsWith(PREFIX)) {
            return null;
        }
        String rest = filter.substring(PREFIX.length());
        int slash = rest.indexOf('/');
        if (slash <= 0 || slash == rest.length() - 1) {
            return null;
        }
        String shareName = rest.substring(0, slash);
        String baseFilter = rest.substring(slash + 1);
        if (shareName.indexOf('+') >= 0
                || shareName.indexOf('#') >= 0
                || shareName.indexOf('\u0000') >= 0) {
            return null;
        }
        if (!isValidFilter(baseFilter) || baseFilter.startsWith(PREFIX)) {
            return null;
        }
        return new Parsed(shareName, baseFilter);
    }

    /**
     * 是否结构上属于共享过滤器（不保证合法）。
     *
     * @param filter 主题过滤器
     * @return 是否以 {@code $share/} 开头
     */
    public static boolean isShared(String filter) {
        return filter != null && filter.startsWith(PREFIX);
    }

    /**
     * 校验主题过滤器语法。
     *
     * @param filter 主题过滤器
     * @return 是否合法
     */
    public static boolean isValidFilter(String filter) {
        if (filter == null || filter.isEmpty() || filter.indexOf('\u0000') >= 0) {
            return false;
        }
        String[] levels = TopicUtils.splitTopic(filter);
        for (int i = 0; i < levels.length; i++) {
            String level = levels[i];
            if ("#".equals(level)) {
                return i == levels.length - 1;
            }
            if (level.indexOf('#') >= 0) {
                return false;
            }
            if (level.indexOf('+') >= 0 && !"+".equals(level)) {
                return false;
            }
        }
        return true;
    }
}
