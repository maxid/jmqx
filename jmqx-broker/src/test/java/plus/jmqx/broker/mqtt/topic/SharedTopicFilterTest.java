package plus.jmqx.broker.mqtt.topic;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SharedTopicFilterTest {

    @Test
    void parsesValidSharedFilters() {
        SharedTopicFilter.Parsed parsed = SharedTopicFilter.parse("$share/g/sensor/+");
        assertEquals("g", parsed.shareName());
        assertEquals("sensor/+", parsed.baseFilter());

        assertEquals("g", SharedTopicFilter.parse("$share/g/#").shareName());
        assertEquals("#", SharedTopicFilter.parse("$share/g/#").baseFilter());
        assertEquals("sensor/", SharedTopicFilter.parse("$share/g/sensor/").baseFilter());
        assertEquals("/", SharedTopicFilter.parse("$share/g//").baseFilter());
        assertEquals("$shareh/f", SharedTopicFilter.parse("$share/g/$shareh/f").baseFilter());
    }

    @Test
    void rejectsInvalidSharedFilters() {
        assertNull(SharedTopicFilter.parse("$share/"));
        assertNull(SharedTopicFilter.parse("$share/g"));
        assertNull(SharedTopicFilter.parse("$share//f"));
        assertNull(SharedTopicFilter.parse("$share/g/"));
        assertNull(SharedTopicFilter.parse("$share/g+/f"));
        assertNull(SharedTopicFilter.parse("$share/g#/f"));
        assertNull(SharedTopicFilter.parse("$share/g/$share/h/f"));
        assertNull(SharedTopicFilter.parse("$share/g/a/#/b"));
        assertNull(SharedTopicFilter.parse("$share/g/a+"));
        assertNull(SharedTopicFilter.parse("$share/g/a#"));
        assertEquals(SharedTopicFilter.Status.INVALID, SharedTopicFilter.status("$share/g/"));
    }

    @Test
    void leavesNonSharedFiltersAlone() {
        assertEquals(SharedTopicFilter.Status.NOT_SHARED, SharedTopicFilter.status("sensor/#"));
        assertEquals(SharedTopicFilter.Status.NOT_SHARED, SharedTopicFilter.status("server/$share/g/f"));
        assertEquals(SharedTopicFilter.Status.NOT_SHARED, SharedTopicFilter.status(null));
        assertFalse(SharedTopicFilter.isShared("sensor/#"));
        assertTrue(SharedTopicFilter.isShared("$share/g/f"));
    }

    @Test
    void validatesBaseFilterWildcardPlacement() {
        assertTrue(SharedTopicFilter.isValidFilter("a/#"));
        assertTrue(SharedTopicFilter.isValidFilter("#"));
        assertTrue(SharedTopicFilter.isValidFilter("a/+/b"));
        assertTrue(SharedTopicFilter.isValidFilter("+/+"));
        assertTrue(SharedTopicFilter.isValidFilter("a/"));
        assertTrue(SharedTopicFilter.isValidFilter("/"));
        assertFalse(SharedTopicFilter.isValidFilter("a/#/b"));
        assertFalse(SharedTopicFilter.isValidFilter("a+"));
        assertFalse(SharedTopicFilter.isValidFilter("#/a"));
        assertFalse(SharedTopicFilter.isValidFilter("a/#x"));
        assertFalse(SharedTopicFilter.isValidFilter(""));
        assertFalse(SharedTopicFilter.isValidFilter("a\u0000b"));
    }
}
