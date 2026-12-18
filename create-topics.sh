#!/bin/sh
set -eu

DIR=$(cd "$(dirname "$0")" && pwd)
BS=${BS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}
PREFIX=${1:?укажите префикс выходных топиков: create-topics.sh <префикс>}

if command -v kafka-topics.sh >/dev/null 2>&1; then
    KBIN=""
else
    KBIN="${KAFKA_HOME:-/opt/kafka}/bin/"
fi

for t in transfers "$PREFIX.ledger" "$PREFIX.balances" "$PREFIX.duplicates" "$PREFIX.dedup-store" "$PREFIX.balances-store"; do
    "${KBIN}kafka-topics.sh" --bootstrap-server "$BS" --delete --if-exists --topic "$t" >/dev/null 2>&1 || true
done

create() {
    "${KBIN}kafka-topics.sh" --bootstrap-server "$BS" --create --topic "$1" \
        --partitions 6 --replication-factor 3 \
        --config min.insync.replicas=2 --config "$2" >/dev/null
}

create transfers     "retention.ms=-1"
create "$PREFIX.ledger"     "retention.ms=-1"
create "$PREFIX.balances"   "cleanup.policy=compact"
create "$PREFIX.duplicates" "retention.ms=-1"

for t in transfers "$PREFIX.ledger" "$PREFIX.balances" "$PREFIX.duplicates"; do
    "${KBIN}kafka-topics.sh" --bootstrap-server "$BS" --describe --topic "$t" | head -1
done
