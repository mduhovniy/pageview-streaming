#!/usr/bin/env bash
# Three partitions, keyed by event ID, and a broker-assigned arrival clock for both consumers.
set -euo pipefail

broker="${KAFKA_BOOTSTRAP_SERVERS:?}"
topic="${KAFKA_TOPIC:?}"
partitions="${KAFKA_PARTITIONS:-3}"
topics=(/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$broker" --topic "$topic")
"${topics[@]}" --create --if-not-exists --partitions "$partitions" --replication-factor 1 \
    --config message.timestamp.type=LogAppendTime --config retention.ms=604800000

description=$("${topics[@]}" --describe)
count=$(sed -n 's/.*PartitionCount:[[:space:]]*\([0-9]*\).*/\1/p' <<<"$description" | head -1)
if [ "${count:-0}" -lt "$partitions" ]; then
    # A topic from an older single-partition setup. Partitions can be added, never removed.
    "${topics[@]}" --alter --partitions "$partitions"
    description=$("${topics[@]}" --describe)
    count=$(sed -n 's/.*PartitionCount:[[:space:]]*\([0-9]*\).*/\1/p' <<<"$description" | head -1)
fi
if [ "$count" != "$partitions" ]; then
    echo "$topic requires exactly $partitions partitions. Found: $description" >&2
    exit 1
fi

# --if-not-exists leaves the configuration of an existing topic untouched.
if [[ "$description" != *"message.timestamp.type=LogAppendTime"* ]]; then
    /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$broker" --entity-type topics \
        --entity-name "$topic" --alter --add-config message.timestamp.type=LogAppendTime
    description=$("${topics[@]}" --describe)
fi
grep -F 'message.timestamp.type=LogAppendTime' <<<"$description"
echo "$topic has $count partitions"
