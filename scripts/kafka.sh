#!/bin/sh
set -eu

: "${KAFKA_HOME:?Set KAFKA_HOME to the Apache Kafka binary distribution}"
broker=${METEOR_KAFKA_BROKER:-127.0.0.1:9092}
controller_port=${METEOR_KAFKA_CONTROLLER_PORT:-9093}

case "$broker" in
    127.0.0.1:*) broker_port=${broker#127.0.0.1:} ;;
    *) echo 'The native Kafka broker must bind to 127.0.0.1.' >&2; exit 1 ;;
esac
for port in "$broker_port" "$controller_port"; do
    case "$port" in
        ''|*[!0-9]*) echo 'Kafka ports must be numeric.' >&2; exit 1 ;;
    esac
done

state="$PWD/.local/kafka"
config="$state/server.properties"
mkdir -p "$state"
cat > "$config" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:$controller_port
listeners=PLAINTEXT://$broker,CONTROLLER://127.0.0.1:$controller_port
advertised.listeners=PLAINTEXT://$broker
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$state/data
auto.create.topics.enable=false
default.replication.factor=1
min.insync.replicas=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.retention.hours=24
log.retention.bytes=268435456
log.segment.bytes=67108864
EOF

if [ ! -f "$state/data/meta.properties" ]; then
    cluster_id=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)
    "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone -t "$cluster_id" -c "$config"
fi

export LOG_DIR="$state/logs"
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms256m -Xmx512m}"

exec "$KAFKA_HOME/bin/kafka-server-start.sh" "$config"
