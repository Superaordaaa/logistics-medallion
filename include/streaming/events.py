"""Jadwal kirim event GPS untuk producer Kafka (Fase 5b). Logika murni, tanpa Kafka, supaya bisa dites.

Sumber: ping BERSIH generator telemetri 5a (generate_pings), jadi isinya konsisten dengan batch.
Lalu dikotori seperti di lapangan, dan semua kotorannya dicatat (kunci jawaban untuk menguji Spark):
  - telat sedikit : ±0,7% event dikirim 1–5 menit setelah event_ts   → watermark 10 menit masih menerima
  - telat banyak  : ±0,3% event dikirim 11–20 menit setelah event_ts → harus dibuang watermark
  - dobel         : ±0,3% event dikirim ulang 2–30 detik kemudian (event_id sama, seperti device yang retry)
Event normal dikirim tepat di event_ts. Urutan kirim = urutan send_at, jadi event telat muncul "di antara" event baru.

event_ts tanpa zona waktu, diperlakukan UTC seperti di Spark 5a.
"""
from __future__ import annotations

import datetime as dt
import random
from dataclasses import dataclass, field

from generator.telemetry import TRUCKS, generate_pings

LATE_SMALL, LATE_BIG, DUP = 0.007, 0.003, 0.003


@dataclass
class Stats:
    events: int = 0          # event unik
    late_small: int = 0
    late_big: int = 0        # lebih telat dari watermark 10 menit
    duplicates: int = 0
    late_big_ids: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {"events": self.events, "late_small": self.late_small, "late_big": self.late_big,
                "duplicates": self.duplicates, "sent": self.events + self.duplicates}


def event_id(truck_id: str, ts: dt.datetime) -> str:
    """Deterministik: truk + detik. Kunci dedupe di Spark/silver."""
    return f"{truck_id}-{ts:%Y%m%d%H%M%S}"


def to_event(ping: dict) -> dict:
    return {
        "event_id": event_id(ping["truck_id"], ping["event_ts"]),
        "truck_id": ping["truck_id"],
        "event_type": "GPS_PING",
        "event_ts": ping["event_ts"].strftime("%Y-%m-%dT%H:%M:%S"),
        "lat": ping["lat"],
        "lon": ping["lon"],
        "speed_kmh": ping["speed_kmh"],
        "odometer_km": ping["odometer_km"],
        "ignition_on": ping["ignition_on"],
    }


def build_schedule(day: dt.date, start: dt.time, end: dt.time, trucks: list[str] | None = None,
                   seed: str = "stream") -> tuple[list[tuple[dt.datetime, dict]], Stats]:
    """[(send_at, event)] urut send_at, untuk event_ts di [start, end) pada `day`, plus statistik kotorannya."""
    lo, hi = dt.datetime.combine(day, start), dt.datetime.combine(day, end)
    stats, out = Stats(), []
    for truck in trucks or TRUCKS:
        r = random.Random(f"{seed}|{truck}|{day}")
        for ping in generate_pings(truck, day):
            ts = ping["event_ts"]
            if not lo <= ts < hi:
                continue
            ev = to_event(ping)
            stats.events += 1
            x = r.random()
            if x < LATE_BIG:
                send_at = ts + dt.timedelta(seconds=r.randint(11 * 60, 20 * 60))
                stats.late_big += 1
                stats.late_big_ids.append(ev["event_id"])
            elif x < LATE_BIG + LATE_SMALL:
                send_at = ts + dt.timedelta(seconds=r.randint(60, 5 * 60))
                stats.late_small += 1
            else:
                send_at = ts
            out.append((send_at, ev))
            if r.random() < DUP:
                out.append((send_at + dt.timedelta(seconds=r.randint(2, 30)), ev))
                stats.duplicates += 1
    out.sort(key=lambda x: (x[0], x[1]["event_id"]))
    return out, stats
