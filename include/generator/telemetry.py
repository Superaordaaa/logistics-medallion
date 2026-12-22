"""Generator telemetri GPS truk: 1 ping tiap 10 detik (Fase 5a).

Tiap truk punya rute tetap dan bolak-balik di rute itu. Sekitar 15% hari truk libur (diam seharian).
Speed, odometer, dan posisi saling konsisten:
  speed acak di sekitar rata-rata → jarak tiap ping = speed × 10 detik → odometer & posisi ikut jarak itu.
Posisi diinterpolasi lurus di antara dua kota. Jarak jalan tol lebih panjang dari garis lurus,
jadi jarak tempuh harus dihitung dari odometer, bukan dari lat/lon.
Antar hari nyambung: posisi awal = kota tempat truk berhenti kemarin, odometer = odometer akhir kemarin.
Rute > 300 km ada istirahat 35–60 menit; kadang macet 5–20 menit. Lalu datanya dikotori (lihat _make_dirty),
dan angka yang benar disimpan sebagai kunci jawaban untuk mengecek hasil Spark.

  python include/generator/telemetry.py                     # cek 1 truk 1 hari
  python include/generator/telemetry.py --day 2026-06-18 --end 2026-12-16 --out data/telemetry
"""
from __future__ import annotations

import argparse
import datetime as dt
import random
from functools import lru_cache
from pathlib import Path
from typing import NamedTuple

from generator.fleet import ROUTES

PING_SECONDS = 10
PINGS_PER_DAY = 24 * 3600 // PING_SECONDS
TRUCKS = [f"T{i:03d}" for i in range(1, 31)]
EPOCH = dt.date(2026, 1, 1)   # hari pertama simulasi: odometer & arah dihitung dari sini
AVG_SPEED_KMH = 60
IDLE_DAY_RATE = 0.15

CITIES = {
    "Jakarta": (-6.200, 106.845), "Surabaya": (-7.257, 112.752), "Bandung": (-6.917, 107.619),
    "Semarang": (-6.966, 110.420), "Yogyakarta": (-7.797, 110.370), "Malang": (-7.983, 112.621),
    "Merak": (-5.931, 105.995), "Cikarang": (-6.261, 107.153), "Cirebon": (-6.732, 108.552),
    "Solo": (-7.575, 110.824),
}


def _rng(*parts) -> random.Random:
    return random.Random("|".join(str(p) for p in parts))


def truck_route(truck_id: str) -> tuple[str, str, float]:
    """Rute tetap truk: (kota asal, kota tujuan, jarak km). Truk ke-n pakai rute ke-(n mod 8)."""
    _, origin, dest, km, _, _ = ROUTES[(int(truck_id[1:]) - 1) % len(ROUTES)]
    return origin, dest, float(km)


def has_trip(truck_id: str, day: dt.date) -> bool:
    return _rng("trip", truck_id, day).random() >= IDLE_DAY_RATE


def day_start(truck_id: str, day: dt.date) -> tuple[float, int]:
    """Odometer awal hari ini & jumlah perjalanan sebelumnya (genap = truk ada di kota asal)."""
    _, _, km = truck_route(truck_id)
    trips = sum(has_trip(truck_id, EPOCH + dt.timedelta(days=d)) for d in range((day - EPOCH).days))
    return _rng("odo", truck_id).uniform(100_000, 300_000) + trips * km, trips


def _clean_day(truck_id: str, day: dt.date) -> tuple[list[dict], dict]:
    """Perjalanan bersih satu hari + kunci jawaban (angka yang harus didapat Spark)."""
    r = _rng("telemetry", truck_id, day)
    origin, dest, route_km = truck_route(truck_id)
    odometer, trips = day_start(truck_id, day)
    if trips % 2:                         # perjalanan ganjil: sekarang lagi di kota tujuan, pulang
        origin, dest = dest, origin
    (lat_a, lon_a), (lat_b, lon_b) = CITIES[origin], CITIES[dest]

    # Rute jauh berangkat 01:00–03:59, sisanya 03:00–06:59, supaya rute terjauh
    # (780 km: ±13 jam + istirahat + macet) tetap sampai sebelum tengah malam
    first_hour = 1 if route_km > 300 else 3
    depart_at = dt.datetime.combine(day, dt.time(r.randint(first_hour, first_hour + 3), r.randint(0, 59)))
    trip_today = has_trip(truck_id, day)
    # Rute > 300 km: istirahat 35–60 menit di tengah jalan, mesin mati
    rest_at_km = route_km / 2 if route_km > 300 else None
    rest_pings = r.randint(35, 60) * 60 // PING_SECONDS
    travelled, resting, jam_left, rows = 0.0, 0, 0, []
    stops = 0

    for i in range(PINGS_PER_DAY):
        ts = dt.datetime.combine(day, dt.time()) + dt.timedelta(seconds=i * PING_SECONDS)
        on_trip = trip_today and ts >= depart_at and travelled < route_km
        if on_trip and rest_at_km is not None and travelled >= rest_at_km:
            resting, rest_at_km, stops = rest_pings, None, stops + 1
        moving = on_trip and not resting
        if resting:
            resting -= 1
        if moving:
            if not jam_left and r.random() < 0.002:        # macet 5–20 menit
                jam_left = r.randint(5, 20) * 60 // PING_SECONDS
            if jam_left:
                jam_left -= 1
                speed_kmh = round(r.uniform(3, 15), 1)
            else:
                speed_kmh = round(max(20.0, r.gauss(AVG_SPEED_KMH, 12)), 1)
            step_km = min(speed_kmh * PING_SECONDS / 3600, route_km - travelled)
            travelled += step_km
            odometer += step_km
        else:
            speed_kmh = 0.0

        progress = travelled / route_km
        rows.append({
            "truck_id": truck_id,
            "event_ts": ts,
            "lat": round(lat_a + (lat_b - lat_a) * progress, 6),
            "lon": round(lon_a + (lon_b - lon_a) * progress, 6),
            "speed_kmh": speed_kmh,
            "odometer_km": round(odometer, 3),
            "ignition_on": moving,
        })

    if trip_today and travelled < route_km:
        raise RuntimeError(f"{truck_id} {day}: belum sampai tujuan di akhir hari")
    truth = {
        "truck_id": truck_id,
        "km": round(travelled, 3),
        "moving_hours": round(sum(x["ignition_on"] for x in rows) * PING_SECONDS / 3600, 4),
        "stops_over_30m": stops,
    }
    return rows, truth


def _make_dirty(rows: list[dict], truck_id: str, day: dt.date, truth: dict) -> list[dict]:
    """Kotori data seperti di lapangan. Jumlah tiap jenis kotoran dicatat di truth.

    - sinyal hilang : 0–3 jeda 1–10 menit saat jalan (ping-nya tidak ada)
    - GPS loncat    : ±0,03% ping, lat/lon meleset 0,5–2 derajat (puluhan–ratusan km)
    - odometer error: ±0,02% ping, odometer terbaca 0
    - ping dobel    : ±0,3% ping terkirim dua kali
    - urutan acak   : ping tidak datang berurutan
    Ping pertama & terakhir hari itu dibiarkan bersih, dan dua ping rusak tidak pernah bersebelahan.
    """
    r = _rng("dirty", truck_id, day)
    rows = [dict(x) for x in rows]
    n = len(rows)

    drop: set[int] = set()
    moving_idx = [i for i, x in enumerate(rows) if x["ignition_on"]]
    if moving_idx:
        for _ in range(r.randint(0, 3)):
            start = r.choice(moving_idx)
            drop.update(range(start, min(start + r.randint(6, 60), n - 1)))

    damaged: set[int] = set()
    jumps = glitches = 0
    for i in range(1, n - 1):
        if i in drop or i - 1 in damaged:
            continue
        x = r.random()
        if x < 0.0003:
            rows[i]["lat"] = round(rows[i]["lat"] + r.choice([-1, 1]) * r.uniform(0.5, 2), 6)
            damaged.add(i)
            jumps += 1
        elif x < 0.0005:
            rows[i]["odometer_km"] = 0.0
            damaged.add(i)
            glitches += 1
    # ping setelah yang rusak jangan sampai hilang, supaya kerusakannya tetap bisa dikenali
    drop -= {i + 1 for i in damaged}

    kept = [x for i, x in enumerate(rows) if i not in drop]
    dups = [dict(x) for x in r.sample(kept, k=len(kept) * 3 // 1000)]
    out = kept + dups
    r.shuffle(out)
    truth.update(gap_pings=len(drop), gps_jumps=jumps, odometer_glitches=glitches, duplicate_pings=len(dups))
    return out


def generate_day(truck_id: str, day: dt.date) -> tuple[list[dict], dict]:
    """(ping kotor, kunci jawaban) untuk satu truk satu hari."""
    if day < EPOCH:
        raise ValueError(f"tanggal sebelum {EPOCH} tidak didukung")
    rows, truth = _clean_day(truck_id, day)
    return _make_dirty(rows, truck_id, day, truth), truth


def generate_pings(truck_id: str, day: dt.date) -> list[dict]:
    """Ping bersih (tanpa kotoran), dipakai untuk cek cepat."""
    if day < EPOCH:
        raise ValueError(f"tanggal sebelum {EPOCH} tidak didukung")
    return _clean_day(truck_id, day)[0]


class Trip(NamedTuple):
    route_id: str
    outbound: bool          # True = asal → tujuan sesuai ROUTES; False = pulang (dari tujuan ke asal)
    depart_at: dt.datetime  # ping jalan pertama
    arrive_at: dt.datetime  # ping jalan terakhir
    km: float


@lru_cache(maxsize=None)
def trip_window(truck_id: str, day: dt.date) -> Trip | None:
    """Perjalanan truk hari itu menurut telemetri, atau None kalau truk libur.

    Dibaca dari ping bersih, jadi generator shipment memakai jam berangkat & sampai yang sama persis dengan GPS.
    """
    if not has_trip(truck_id, day):
        return None
    moving = [x["event_ts"] for x in generate_pings(truck_id, day) if x["ignition_on"]]
    _, trips = day_start(truck_id, day)
    route = ROUTES[(int(truck_id[1:]) - 1) % len(ROUTES)]
    return Trip(route[0], trips % 2 == 0, moving[0], moving[-1], float(route[3]))


def write_day(day: dt.date, out_dir: str) -> Path:
    """Semua truk, satu hari:
      <out_dir>/pings/dt=YYYY-MM-DD/pings.parquet   data kotor (folder dt= dikenali Spark sebagai partisi)
      <out_dir>/truth/dt=YYYY-MM-DD/truth.parquet   kunci jawaban per truk
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    pings, truths = [], []
    for truck in TRUCKS:
        rows, truth = generate_day(truck, day)
        pings += rows
        truths.append(truth)
    for name, data in (("pings", pings), ("truth", truths)):
        path = Path(out_dir) / name / f"dt={day}" / f"{name}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(data), path)
    return Path(out_dir) / "pings" / f"dt={day}" / "pings.parquet"


def write_range(start: dt.date, end: dt.date, out_dir: str, workers: int = 4) -> int:
    """Tulis semua hari start..end (inklusif) paralel. Return jumlah hari."""
    from concurrent.futures import ProcessPoolExecutor

    days = [start + dt.timedelta(days=d) for d in range((end - start).days + 1)]
    with ProcessPoolExecutor(workers) as pool:
        for path in pool.map(write_day, days, [out_dir] * len(days)):
            print(path, flush=True)
    return len(days)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", default="2026-12-01")
    ap.add_argument("--end", help="hari terakhir untuk rentang (default = --day)")
    ap.add_argument("--out", help="folder output Parquet; kosong = cuma cek 1 truk")
    ap.add_argument("--workers", type=int, default=4)
    a = ap.parse_args()
    day = dt.date.fromisoformat(a.day)
    if a.out:
        write_range(day, dt.date.fromisoformat(a.end or a.day), a.out, a.workers)
    else:
        rows = generate_pings("T001", day)
        moving = [x for x in rows if x["ignition_on"]]
        print(len(rows), "baris |", truck_route("T001"), "| jalan", round(len(moving) * PING_SECONDS / 3600, 2), "jam",
              "| jarak", round(rows[-1]["odometer_km"] - rows[0]["odometer_km"], 3), "km")
