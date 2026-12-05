#!/bin/sh
set -eu

: "${KAFKA_HOME:?Set KAFKA_HOME to the Apache Kafka binary distribution}"
broker=${METEOR_KAFKA_BROKER:-127.0.0.1:9092}
incoming=${METEOR_KAFKA_TOPIC:-incoming-events}
processed=${METEOR_PROCESSED_TOPIC:-processed-events}
failed=${METEOR_FAILED_TOPIC:-failed-events}
aggregate=${METEOR_AGGREGATION_TOPIC:-aggregation-events}

if [ "$incoming" = "$processed" ] || [ "$incoming" = "$failed" ] || [ "$processed" = "$failed" ] ||
    [ "$aggregate" = "$incoming" ] || [ "$aggregate" = "$processed" ] || [ "$aggregate" = "$failed" ]; then
    echo 'Pipeline topics must be distinct.' >&2
    exit 1
fi

for topic in "$incoming" "$processed" "$failed"; do
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$broker" \
        --create --if-not-exists --partitions "${METEOR_PIPELINE_PARTITIONS:-1}" --replication-factor 1 --topic "$topic"
done

"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$broker" --create --if-not-exists \
    --partitions "${METEOR_AGGREGATION_PARTITIONS:-3}" --replication-factor 1 --topic "$aggregate"
