package plus.jmqx.broker.mqtt.topic;

import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.topic.impl.TreeTopicFilter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicMatcherTest {

    private static final String[] FILTERS = {
            "#", "+", "a", "a/#", "a/+", "a/b", "+/b", "a/+/c", "a/", "/+", "a//b", "$SYS/#",
            "+/#", "a/+/#"
    };

    private static final String[] TOPICS = {
            "a", "a/b", "a/b/c", "a/", "a//b", "b", "/b", "$SYS/x"
    };

    @Test
    void matchesTreeNodeSemantics() {
        for (String filter : FILTERS) {
            for (String topic : TOPICS) {
                assertEquals(treeMatches(filter, topic), TopicMatcher.matches(filter, topic),
                        "filter=[" + filter + "] topic=[" + topic + "]");
            }
        }
    }

    @Test
    void matchesParentLevelHashAndIsolatesSystemTopics() {
        assertTrue(TopicMatcher.matches("a/#", "a/b"));
        assertTrue(TopicMatcher.matches("a/#", "a"));
        assertTrue(TopicMatcher.matches("#", "a"));
        assertTrue(TopicMatcher.matches("a/+", "a/"));
        assertFalse(TopicMatcher.matches("a/+", "a"));
        assertFalse(TopicMatcher.matches("#", "$SYS/x"));
        assertFalse(TopicMatcher.matches("+/x", "$SYS/x"));
        assertTrue(TopicMatcher.matches("$SYS/#", "$SYS/x"));
    }

    @Test
    void treeUsesTheSameParentAndSystemTopicSemantics() {
        assertTrue(treeMatches("a/#", "a"));
        assertFalse(treeMatches("#", "$SYS/x"));
        assertFalse(treeMatches("+/x", "$SYS/x"));
        assertTrue(treeMatches("$SYS/#", "$SYS/x"));
    }

    @Test
    void rejectsNullAndEmptyInputs() {
        assertFalse(TopicMatcher.matches(null, "a"));
        assertFalse(TopicMatcher.matches("a", null));
        assertFalse(TopicMatcher.matches("", ""));
        assertFalse(TopicMatcher.matches("a", ""));
    }

    @Test
    void rejectsIllegalFilterWildcardPlacement() {
        assertFalse(TopicMatcher.matches("a/#/b", "a/b"));
    }

    @Test
    void matchesDeepLevelsWithoutRecursion() {
        String deepFilter = deepTopic(10_000, "a");
        assertTrue(TopicMatcher.matches(deepFilter, deepFilter));
        String lastLevelDiffers = deepFilter.substring(0, deepFilter.length() - 1) + "b";
        assertFalse(TopicMatcher.matches(deepFilter, lastLevelDiffers));
    }

    private static String deepTopic(int levels, String level) {
        StringBuilder builder = new StringBuilder(levels * 2);
        for (int i = 0; i < levels; i++) {
            if (i > 0) {
                builder.append('/');
            }
            builder.append(level);
        }
        return builder.toString();
    }

    private static boolean treeMatches(String filter, String topic) {
        TreeTopicFilter tree = new TreeTopicFilter();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        tree.addSubscribeTopic(new SubscribeTopic(filter, MqttQoS.AT_MOST_ONCE, session));
        return !tree.getSubscribeByTopic(topic, MqttQoS.AT_MOST_ONCE).isEmpty();
    }
}
