# Counter Source Connector

[![CI](https://github.com/MbarekDev-Lab/kafka-connect-counter-source/actions/workflows/ci.yml/badge.svg)](https://github.com/MbarekDev-Lab/kafka-connect-counter-source/actions/workflows/ci.yml)

Kleiner Kafka-Connect-Source-Connector in Java. Er erzeugt fortlaufende Events (`id`, `message`, `created_at`)
und merkt sich über **Offsets**, wo er aufgehört hat.

| Klasse | Aufgabe |
|---|---|
| `CounterSourceConfig` | Konfiguration und Validierung (`topic`, `batch.size`, `poll.interval.ms`) |
| `CounterSourceConnector` | Prüft die Config und verteilt die Arbeit auf Tasks |
| `CounterSourceTask` | `poll()` liefert Records, `start()` liest den gespeicherten Offset |

## Starten (lokal, Kafka 3.7.0, KRaft, Java 17+)

1. Kafka herunterladen:
   ```
   curl -O https://archive.apache.org/dist/kafka/3.7.0/kafka_2.13-3.7.0.tgz
   tar -xzf kafka_2.13-3.7.0.tgz
   export KAFKA_HOME="$PWD/kafka_2.13-3.7.0"
   ```
2. Connector bauen (inkl. Tests):
   ```
   mvn clean package
   ```
3. Plugin installieren:
   ```
   mkdir -p "$KAFKA_HOME/plugins/counter-source"
   cp target/kafka-connect-counter-source-0.1.0.jar "$KAFKA_HOME/plugins/counter-source/"
   echo "plugin.path=$KAFKA_HOME/plugins" >> "$KAFKA_HOME/config/connect-standalone.properties"
   ```
4. Kafka starten (Terminal 1):
   ```
   KAFKA_CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
   "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$KAFKA_CLUSTER_ID" -c "$KAFKA_HOME/config/kraft/server.properties"
   "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_HOME/config/kraft/server.properties"
   ```
5. Kafka Connect starten (Terminal 2, im Projektordner):
   ```
   "$KAFKA_HOME/bin/connect-standalone.sh" "$KAFKA_HOME/config/connect-standalone.properties" config/counter-source.properties
   ```
6. Records ansehen (Terminal 3):
   ```
   "$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server localhost:9092 --topic counter-events --from-beginning
   ```
7. Offset-Test: Connect in Terminal 2 mit `Ctrl+C` stoppen, dann Schritt 5 erneut ausführen.
   Die IDs laufen weiter, statt wieder bei 1 zu beginnen. Die Offsets liegen in `/tmp/connect.offsets`.

## Wichtig zu wissen

- **At-least-once:** Bei hartem Abbruch (`kill -9`) vor dem Offset-Flush kann der letzte Batch doppelt kommen.
- Offsets werden als JSON gespeichert. Deshalb liest der Task sie als `Number` und nicht als `Long`.
- Für eine echte Quelle (z. B. SAP OData) ersetzt du den Zähler in `poll()` durch den HTTP-Aufruf
  und speicherst als Offset z. B. den `$skiptoken` oder einen Delta-Token.
