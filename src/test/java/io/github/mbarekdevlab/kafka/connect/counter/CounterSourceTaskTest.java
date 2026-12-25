package io.github.mbarekdevlab.kafka.connect.counter;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CounterSourceTaskTest {

    private static Map<String, String> props() {
        Map<String, String> props = new HashMap<>();
        props.put("topic", "test-topic");
        props.put("batch.size", "3");
        props.put("poll.interval.ms", "0");
        return props;
    }

    /** Fake offset store: always returns the given stored offset (or null). */
    private static class FakeOffsetReader implements OffsetStorageReader {
        private final Map<String, Object> stored;

        FakeOffsetReader(Map<String, Object> stored) {
            this.stored = stored;
        }

        @Override
        public <T> Map<String, Object> offset(Map<String, T> partition) {
            return stored;
        }

        @Override
        public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
            return Collections.emptyMap();
        }
    }

    private static CounterSourceTask startTask(Map<String, Object> storedOffset) {
        CounterSourceTask task = new CounterSourceTask();
        task.initialize(new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return props();
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return new FakeOffsetReader(storedOffset);
            }
        });
        task.start(props());
        return task;
    }

    @Test
    void startsAtOneWithoutStoredOffset() throws InterruptedException {
        CounterSourceTask task = startTask(null);

        List<SourceRecord> records = task.poll();

        assertEquals(3, records.size());
        long firstId = ((Struct) records.get(0).value()).getInt64("id");
        assertEquals(1L, firstId);
        long lastOffset = ((Number) records.get(2).sourceOffset().get("last_id")).longValue();
        assertEquals(3L, lastOffset);
        task.stop();
    }

    @Test
    void resumesAfterStoredOffset() throws InterruptedException {
        // Integer on purpose: after the JSON round trip Connect may return Integer instead of Long
        Map<String, Object> stored = Collections.singletonMap("last_id", (Object) 41);
        CounterSourceTask task = startTask(stored);

        List<SourceRecord> records = task.poll();

        long firstId = ((Struct) records.get(0).value()).getInt64("id");
        assertEquals(42L, firstId);
        long lastOffset = ((Number) records.get(2).sourceOffset().get("last_id")).longValue();
        assertEquals(44L, lastOffset);
        task.stop();
    }
}
