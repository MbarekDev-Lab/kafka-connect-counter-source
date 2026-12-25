#!/usr/bin/env bash
set -euo pipefail
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="$PROJECT_DIR/kafka"
DATA_DIR="$PROJECT_DIR/kafka-data"
[ -x "$KAFKA_HOME/bin/kafka-server-start.sh" ] || { echo "Kafka not found in $KAFKA_HOME"; exit 1; }
