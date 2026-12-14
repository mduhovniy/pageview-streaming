#!/usr/bin/env bash
# One ordered partition and a broker-assigned arrival clock are required by both consumers.
set -euo pipefail

broker="${KAFKA_BOOTSTRAP_SERVERS:?}"
topic="${KAFKA_TOPIC:?}"
topics=(/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$broker" --topic "$topic")
"${topics[@]}" --create --if-not-exists --partitions 1 --replication-factor 1 \
    --config message.timestamp.type=LogAppendTime --config retention.ms=604800000

description=$("${topics[@]}" --describe)
if ! grep -Eq 'PartitionCount:[[:space:]]*1([[:space:]]|$)' <<<"$description"; then
    echo "$topic requires exactly one partition. Found: $description" >&2
    exit 1
fi

# --if-not-exists leaves the configuration of an existing topic untouched.
if [[ "$description" != *"message.timestamp.type=LogAppendTime"* ]]; then
    /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$broker" --entity-type topics \
        --entity-name "$topic" --alter --add-config message.timestamp.type=LogAppendTime
    description=$("${topics[@]}" --describe)
fi
grep -F 'message.timestamp.type=LogAppendTime' <<<"$description"
