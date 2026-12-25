package io.github.mbarekdevlab.kafka.connect.counter;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;

import java.util.Map;

/** Configuration of the connector: what the user puts into the connector .properties / JSON. */
public class CounterSourceConfig extends AbstractConfig {

    public static final String TOPIC = "topic";
    public static final String BATCH_SIZE = "batch.size";
    public static final String POLL_INTERVAL_MS = "poll.interval.ms";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(TOPIC, Type.STRING, ConfigDef.NO_DEFAULT_VALUE,
                    new ConfigDef.NonEmptyString(), Importance.HIGH,
                    "Kafka topic the records are written to.")
            .define(BATCH_SIZE, Type.INT, 10,
                    ConfigDef.Range.atLeast(1), Importance.MEDIUM,
                    "Number of records returned per poll.")
            .define(POLL_INTERVAL_MS, Type.LONG, 1000L,
                    ConfigDef.Range.atLeast(0), Importance.MEDIUM,
                    "Pause between two polls in milliseconds.");

    public CounterSourceConfig(Map<String, String> props) {
        super(CONFIG_DEF, props);
    }

    public String topic() {
        return getString(TOPIC);
    }

    public int batchSize() {
        return getInt(BATCH_SIZE);
    }

    public long pollIntervalMs() {
        return getLong(POLL_INTERVAL_MS);
    }
}
