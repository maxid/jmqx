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
            "#", "+", "a", "a/#", "a/+", "a/b", "+/b", "a/+/c", "a/", "/+", "a//b", "$SYS/#"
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
    void documentsParentLevelHashBehaviour() {
        assertTrue(TopicMatcher.matches("a/#", "a/b"));
        assertFalse(TopicMatcher.matches("a/#", "a"));
        assertTrue(TopicMatcher.matches("#", "a"));
        assertTrue(TopicMatcher.matches("a/+", "a/"));
        assertFalse(TopicMatcher.matches("a/+", "a"));
    }

    private static boolean treeMatches(String filter, String topic) {
        TreeTopicFilter tree = new TreeTopicFilter();
        MqttSession session = MqttConnection.init(null, null).currentSession();
        tree.addSubscribeTopic(new SubscribeTopic(filter, MqttQoS.AT_MOST_ONCE, session));
        return !tree.getSubscribeByTopic(topic, MqttQoS.AT_MOST_ONCE).isEmpty();
    }
}
