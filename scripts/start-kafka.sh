#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
mkdir -p "$DATA_DIR" "$PROJECT_DIR/config"
SRC="$KAFKA_HOME/config/kraft/server.properties"; FORMAT_OPTS=""
if [ ! -f "$SRC" ]; then SRC="$KAFKA_HOME/config/server.properties"; FORMAT_OPTS="--standalone"; fi
CFG="$PROJECT_DIR/config/server.local.properties"
[ -f "$CFG" ] || sed "s|^log.dirs=.*|log.dirs=$DATA_DIR/broker|" "$SRC" > "$CFG"
if [ ! -f "$DATA_DIR/broker/meta.properties" ]; then
  ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
  "$KAFKA_HOME/bin/kafka-storage.sh" format $FORMAT_OPTS -t "$ID" -c "$CFG"
fi
exec "$KAFKA_HOME/bin/kafka-server-start.sh" "$CFG"
