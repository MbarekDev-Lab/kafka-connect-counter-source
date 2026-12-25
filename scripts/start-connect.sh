#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
JAR="$(ls "$PROJECT_DIR"/target/kafka-connect-counter-source-*.jar 2>/dev/null | head -n1 || true)"
[ -n "$JAR" ] || { echo "Jar not found. Build first: mvn clean package"; exit 1; }
mkdir -p "$PROJECT_DIR/plugins/counter-source" "$DATA_DIR"
cp "$JAR" "$PROJECT_DIR/plugins/counter-source/"
WORKER="$PROJECT_DIR/config/worker.local.properties"
cat > "$WORKER" <<EOF
bootstrap.servers=localhost:9092
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=false
value.converter.schemas.enable=false
offset.storage.file.filename=$DATA_DIR/connect.offsets
offset.flush.interval.ms=10000
plugin.path=$PROJECT_DIR/plugins
EOF
exec "$KAFKA_HOME/bin/connect-standalone.sh" "$WORKER" "$PROJECT_DIR/config/counter-source.properties"
