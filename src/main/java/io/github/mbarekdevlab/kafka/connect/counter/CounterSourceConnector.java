package io.github.mbarekdevlab.kafka.connect.counter;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceConnector;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The connector is the "manager": it validates the config and decides how the work
 * is split into tasks. The actual data reading happens in {@link CounterSourceTask}.
 */
public class CounterSourceConnector extends SourceConnector {

    static final String VERSION = "0.1.0";

    private Map<String, String> props;

    @Override
    public void start(Map<String, String> props) {
        try {
            new CounterSourceConfig(props); // fail fast on invalid config
        } catch (ConfigException e) {
            throw new ConnectException("Invalid configuration for CounterSourceConnector", e);
        }
        this.props = new HashMap<>(props);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return CounterSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        // One counter = one logical source partition, so exactly one task makes sense,
        // regardless of maxTasks. A real SAP/OData connector would split the work here
        // (for example one task per entity set or table).
        return Collections.singletonList(new HashMap<>(props));
    }

    @Override
    public void stop() {
        // nothing to clean up
    }

    @Override
    public ConfigDef config() {
        return CounterSourceConfig.CONFIG_DEF;
    }

    @Override
    public String version() {
        return VERSION;
    }
}
