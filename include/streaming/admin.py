"""Buat topic Kafka lewat AdminClient (dipakai CI, yang tidak punya CLI Kafka). Setara scripts/kafka_topics.sh.

  python -m streaming.admin localhost:9092
"""
from __future__ import annotations

import sys

TOPICS = {"truck-events": {"partitions": 3, "config": {"retention.ms": str(7 * 24 * 3600 * 1000)}}}


def create_topics(bootstrap: str) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=30).topics
    new = [NewTopic(name, spec["partitions"], 1, config=spec["config"])
           for name, spec in TOPICS.items() if name not in existing]
    for name, fut in admin.create_topics(new).items():
        fut.result()
        print(f"topic {name} dibuat")


if __name__ == "__main__":
    create_topics(sys.argv[1] if len(sys.argv) > 1 else "localhost:9092")
