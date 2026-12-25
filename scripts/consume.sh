#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
exec "$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server localhost:9092 --topic "${1:-counter-events}" --from-beginning
