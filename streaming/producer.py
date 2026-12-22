"""Producer Fase 5b: putar ulang telemetri satu hari ke topic Kafka `truck-events`, dipercepat.

  docker compose --profile streaming run --rm producer \
    python producer.py --day 2026-12-21 --start 05:00 --end 07:00 --speed 60

--speed 60 = 1 jam event time dikirim dalam 1 menit. Jadwal (termasuk event telat & dobel) dari
streaming.events.build_schedule; kunci jawabannya ditulis ke data/streaming/answer_key/.

Key Kafka = truck_id → semua event satu truk di partition yang sama, urutan kirimnya terjaga.
acks=all + enable.idempotence: retry producer sendiri tidak membuat dobel di Kafka. Event dobel yang SENGAJA
dibuat jadwal (event_id sama) tetap terkirim dua kali, itu yang harus dibereskan Spark.
"""
from __future__ import annotations

import argparse
import calendar
import datetime as dt
import json
import os
import time
from pathlib import Path

from confluent_kafka import Producer

from streaming.events import build_schedule

ap = argparse.ArgumentParser()
ap.add_argument("--day", default=str(dt.date.today()))
ap.add_argument("--start", default="05:00")
ap.add_argument("--end", default="07:00")
ap.add_argument("--speed", type=float, default=60.0, help="kelipatan waktu nyata; 0 = kirim secepatnya")
ap.add_argument("--topic", default="truck-events")
ap.add_argument("--answer-dir", default="/opt/data/streaming/answer_key")
a = ap.parse_args()

day = dt.date.fromisoformat(a.day)
schedule, stats = build_schedule(day, dt.time.fromisoformat(a.start), dt.time.fromisoformat(a.end))
key_path = Path(a.answer_dir) / f"{a.day}_{a.start.replace(':', '')}-{a.end.replace(':', '')}.json"
key_path.parent.mkdir(parents=True, exist_ok=True)
# data/streaming dipakai bersama: producer (root) menulis kunci jawaban, Spark (uid 185) menulis output & checkpoint
key_path.parent.parent.chmod(0o777)
key_path.write_text(json.dumps({**stats.as_dict(), "day": a.day, "start": a.start, "end": a.end,
                                "late_big_ids": stats.late_big_ids}, indent=1))
print(f"jadwal: {stats.as_dict()} | kunci jawaban: {key_path}", flush=True)

producer = Producer({
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:19092"),
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 50,          # kumpulkan event 50 ms jadi satu batch, lebih hemat dari kirim satu-satu
    # Hash key sama dengan client Java (murmur2). Default librdkafka (CRC32) memetakan truk yang sama ke partition
    # lain: T001 masuk partition 0 di sini, tapi partition 2 lewat kafka-console-producer. Kalau dua producer
    # beda bahasa menulis ke topic yang sama, urutan per truk jadi rusak.
    "partitioner": "murmur2_random",
})
failed = []


def on_delivery(err, msg):
    if err:
        failed.append(str(err))


sim_start, wall_start = schedule[0][0], time.time()
for i, (send_at, ev) in enumerate(schedule, 1):
    if a.speed > 0:   # tunggu sampai jam simulasi sampai di send_at
        wait = (send_at - sim_start).total_seconds() / a.speed - (time.time() - wall_start)
        if wait > 0:
            time.sleep(wait)
    # Timestamp pesan Kafka = jam SIMULASI saat event dikirim (bukan jam laptop), supaya
    # telat = timestamp Kafka − event_ts bisa dihitung konsumen. Retensi 7 hari dihitung dari timestamp ini:
    # putar ulang hari yang sudah > 7 hari lalu → event langsung dihapus Kafka.
    ts_ms = calendar.timegm(send_at.timetuple()) * 1000
    producer.produce(a.topic, key=ev["truck_id"], value=json.dumps(ev), timestamp=ts_ms, on_delivery=on_delivery)
    producer.poll(0)
    if i % 10_000 == 0:
        print(f"  {i}/{len(schedule)} terkirim, jam simulasi {send_at:%H:%M:%S}", flush=True)
producer.flush(30)
print(f"selesai: {len(schedule) - len(failed)}/{len(schedule)} terkirim dalam {time.time() - wall_start:.0f} dtk"
      + (f", GAGAL {len(failed)}: {failed[:3]}" if failed else ""), flush=True)
raise SystemExit(1 if failed else 0)
