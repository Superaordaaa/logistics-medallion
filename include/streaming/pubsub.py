"""Fase 6: stream truk lewat Pub/Sub (pengganti Kafka lokal di cloud).

Spark Structured Streaming tidak punya source untuk Pub/Sub standar (connector Pub/Sub Lite sudah dimatikan Google),
jadi Pub/Sub dijembatani ke file:

  publish()        jadwal event yang sama dengan producer Kafka (streaming.events.build_schedule, termasuk event telat
                   & dobel) → topic. Jam kirim simulasi ikut di field `sent_at`, karena publish_time Pub/Sub tidak bisa
                   diatur (di Kafka itu timestamp pesan).
  pull_to_files()  tarik semua pesan dari subscription, urutkan menurut sent_at, tulis per 1000 event sebagai NDJSON
                   ke GCS, baru ack setelah semua file terunggah. Pesan yang tidak sempat di-ack dikirim ulang Pub/Sub
                   (at-least-once); dobelnya dibuang Spark lewat dropDuplicatesWithinWatermark(event_id).

Kenapa per 1000 event dan urut sent_at: event telat yang dibuang watermark ditentukan oleh batas micro-batch. Spark
membaca satu file per micro-batch (maxFilesPerTrigger=1), jadi hasilnya sama dengan `--max-offsets 1000` dari Kafka.
"""
from __future__ import annotations

import datetime as dt
import json

from streaming.events import build_schedule

CHUNK = 1000


def schedule_messages(day: dt.date, start: dt.time, end: dt.time) -> list[dict]:
    """Event dalam urutan kirim, masing-masing ditambah sent_at (jam simulasi saat dikirim)."""
    schedule, _ = build_schedule(day, start, end)
    return [{**ev, "sent_at": send_at.isoformat()} for send_at, ev in schedule]


def publish(day: dt.date, start: dt.time, end: dt.time, topic: str, publisher=None) -> int:
    """Kirim semua event secepatnya (tanpa jeda simulasi). Return jumlah pesan; gagal satu = exception."""
    if publisher is None:
        from google.cloud import pubsub_v1
        publisher = pubsub_v1.PublisherClient()
    futures = [publisher.publish(topic, json.dumps(m).encode("utf-8"), truck_id=m["truck_id"])
               for m in schedule_messages(day, start, end)]
    for f in futures:
        f.result(timeout=120)
    return len(futures)


def chunk_by_sent_at(messages: list[dict], size: int = CHUNK) -> list[list[dict]]:
    ordered = sorted(messages, key=lambda m: (m["sent_at"], m["event_id"]))
    return [ordered[i:i + size] for i in range(0, len(ordered), size)]


def pull_to_files(subscription: str, out_uri: str, run_id: str, subscriber=None, upload=None,
                  max_messages: int = 1000, max_empty: int = 3) -> tuple[int, int]:
    """Tarik sampai `max_empty` pull berturut-turut kosong (pull sinkron bisa kosong walau pesan masih ada),
    tulis file, lalu ack. Return (jumlah pesan, jumlah file)."""
    if subscriber is None:
        from google.cloud import pubsub_v1
        subscriber = pubsub_v1.SubscriberClient()
    if upload is None:
        upload = _upload_text
    messages, ack_ids, empty = [], [], 0
    while empty < max_empty:
        resp = subscriber.pull(request={"subscription": subscription, "max_messages": max_messages}, timeout=60)
        if not resp.received_messages:
            empty += 1
            continue
        empty = 0
        for rm in resp.received_messages:
            messages.append(json.loads(rm.message.data.decode("utf-8")))
            ack_ids.append(rm.ack_id)
    chunks = chunk_by_sent_at(messages)
    for i, chunk in enumerate(chunks):
        # nama berurutan + diunggah berurutan: file source Spark memproses file terlama dulu
        upload(f"{out_uri.rstrip('/')}/{run_id}-{i:05d}.json", "\n".join(json.dumps(m) for m in chunk) + "\n")
    for i in range(0, len(ack_ids), 1000):   # ack SETELAH semua file aman di GCS
        subscriber.acknowledge(request={"subscription": subscription, "ack_ids": ack_ids[i:i + 1000]})
    return len(messages), len(chunks)


def _upload_text(uri: str, text: str) -> None:
    from job.landing import _client, split_uri

    bucket, name = split_uri(uri)
    _client().bucket(bucket).blob(name).upload_from_string(text, content_type="application/x-ndjson")
