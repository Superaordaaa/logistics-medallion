#!/usr/bin/env bash
# Buat topic Kafka Fase 5b. Aman dijalankan berulang (--if-not-exists).
#   bash scripts/kafka_topics.sh
#
# truck-events: 3 partition, key = truck_id → event satu truk selalu di partition yang sama (urutan terjaga),
#               dan Spark bisa membaca 3 partition paralel. Retensi 7 hari: cukup untuk membaca ulang
#               kalau job streaming mati, setelah itu Kafka menghapusnya sendiri.
set -euo pipefail
KT="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092"

$KT --create --if-not-exists --topic truck-events --partitions 3 --replication-factor 1 \
    --config retention.ms=$((7 * 24 * 3600 * 1000))
$KT --describe --topic truck-events
