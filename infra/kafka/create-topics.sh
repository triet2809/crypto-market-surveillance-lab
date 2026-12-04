#!/bin/bash
# Idempotently creates the lab's Kafka topics. Run by the `kafka-init` compose service.
#
# Every topic is keyed by trading symbol (e.g. "PEPEUSDT"): Kafka only guarantees order
# within a partition, and the detector needs per-symbol event order.
set -euo pipefail

BIN=/opt/kafka/bin
BOOTSTRAP="${BOOTSTRAP:-kafka:9092}"

create() {
  local topic=$1 partitions=$2 retention_ms=$3
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor 1 \
    --config retention.ms="$retention_ms"
}

DAY=86400000
create trades.raw 3 $((7 * DAY))    # high volume, short retention; DB keeps what we need
create klines.1m  3 $((30 * DAY))
create alerts     3 $((30 * DAY))

echo "Topics now present:"
"$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
