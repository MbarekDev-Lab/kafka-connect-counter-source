package io.github.mbarekdevlab.kafka.connect.counter;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * The task is the "worker": poll() is called in a loop and returns records.
 *
 * Offset handling:
 *  - every record carries a source partition ("which source") and a source offset ("how far").
 *  - Connect stores the offset after the records were written to Kafka.
 *  - on start() the task reads the last stored offset and continues from there.
 *
 * Delivery guarantee: at-least-once. If the worker dies before an offset is flushed,
 * the last batch is produced again after the restart.
 */
public class CounterSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(CounterSourceTask.class);

    static final String PARTITION_KEY = "source";
    static final String PARTITION_VALUE = "counter";
    static final String OFFSET_KEY = "last_id";

    private static final Schema VALUE_SCHEMA = SchemaBuilder.struct()
            .name("io.github.mbarekdevlab.kafka.connect.counter.CounterEvent")
            .field("id", Schema.INT64_SCHEMA)
            .field("message", Schema.STRING_SCHEMA)
            .field("created_at", Schema.INT64_SCHEMA)
            .build();

    private String topic;
    private int batchSize;
    private long pollIntervalMs;
    private Map<String, String> sourcePartition;
    private long lastId;
    private volatile boolean running;

    @Override
    public void start(Map<String, String> props) {
        CounterSourceConfig config = new CounterSourceConfig(props);
        this.topic = config.topic();
        this.batchSize = config.batchSize();
        this.pollIntervalMs = config.pollIntervalMs();
        this.sourcePartition = Collections.singletonMap(PARTITION_KEY, PARTITION_VALUE);
        this.lastId = loadLastId();
        this.running = true;
        log.info("CounterSourceTask started, topic={}, resuming after id={}", topic, lastId);
    }

    private long loadLastId() {
        Map<String, Object> offset = context.offsetStorageReader().offset(sourcePartition);
        if (offset == null) {
            return 0L; // first start, nothing stored yet
        }
        Object value = offset.get(OFFSET_KEY);
        // Offsets are stored as JSON, so the number can come back as Integer or Long.
        return value == null ? 0L : ((Number) value).longValue();
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (!running) {
            return null;
        }
        Thread.sleep(pollIntervalMs);
        if (!running) {
            return null; // returning null tells Connect "no data right now"
        }

        List<SourceRecord> records = new ArrayList<>(batchSize);
        for (int i = 0; i < batchSize; i++) {
            long id = ++lastId;
            Struct value = new Struct(VALUE_SCHEMA)
                    .put("id", id)
                    .put("message", "event-" + id)
                    .put("created_at", System.currentTimeMillis());
            records.add(new SourceRecord(
                    sourcePartition,
                    Collections.singletonMap(OFFSET_KEY, id), // stored by Connect for this record
                    topic,
                    null,                                    // let Kafka choose the partition
                    Schema.INT64_SCHEMA, id,                 // key
                    VALUE_SCHEMA, value));                   // value
        }
        log.debug("Returning {} records, last id={}", records.size(), lastId);
        return records;
    }

    @Override
    public void stop() {
        running = false;
        log.info("CounterSourceTask stopped at id={}", lastId);
    }

    @Override
    public String version() {
        return CounterSourceConnector.VERSION;
    }
}
