"""Generator telemetri GPS truk: 1 ping tiap 10 detik (Fase 5a).

Tiap truk punya rute tetap dan bolak-balik di rute itu. Sekitar 15% hari truk libur (diam seharian).
Speed, odometer, dan posisi saling konsisten:
  speed acak di sekitar rata-rata → jarak tiap ping = speed × 10 detik → odometer & posisi ikut jarak itu.
Posisi diinterpolasi lurus di antara dua kota. Jarak jalan tol lebih panjang dari garis lurus,
jadi jarak tempuh harus dihitung dari odometer, bukan dari lat/lon.
Antar hari nyambung: posisi awal = kota tempat truk berhenti kemarin, odometer = odometer akhir kemarin.
Data kotor (GPS loncat, odometer mundur, sinyal hilang, ping dobel) ditambahkan di langkah berikutnya.

  python include/generator/telemetry.py                     # cek 1 truk 1 hari
  python include/generator/telemetry.py --day 2026-12-01 --out data/telemetry   # 30 truk → Parquet
"""
from __future__ import annotations

import argparse
import datetime as dt
import random
from pathlib import Path

from generator.generate_data import ROUTES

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


def generate_pings(truck_id: str, day: dt.date) -> list[dict]:
    if day < EPOCH:
        raise ValueError(f"tanggal sebelum {EPOCH} tidak didukung")
    r = _rng("telemetry", truck_id, day)
    origin, dest, route_km = truck_route(truck_id)
    odometer, trips = day_start(truck_id, day)
    if trips % 2:                         # perjalanan ganjil: sekarang lagi di kota tujuan, pulang
        origin, dest = dest, origin
    (lat_a, lon_a), (lat_b, lon_b) = CITIES[origin], CITIES[dest]

    # Berangkat 04:00–08:59 supaya rute terjauh (780 km, ±13 jam) tetap sampai sebelum tengah malam
    depart_at = dt.datetime.combine(day, dt.time(r.randint(4, 8), r.randint(0, 59)))
    trip_today = has_trip(truck_id, day)
    travelled = 0.0
    rows = []

    for i in range(PINGS_PER_DAY):
        ts = dt.datetime.combine(day, dt.time()) + dt.timedelta(seconds=i * PING_SECONDS)
        moving = trip_today and ts >= depart_at and travelled < route_km
        if moving:
            speed_kmh = round(max(5.0, r.gauss(AVG_SPEED_KMH, 12)), 1)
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
    return rows


def write_day(day: dt.date, out_dir: str) -> Path:
    """Semua truk, satu hari → <out_dir>/dt=YYYY-MM-DD/pings.parquet (folder dt= dikenali Spark sebagai partisi)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = [row for truck in TRUCKS for row in generate_pings(truck, day)]
    path = Path(out_dir) / f"dt={day}" / "pings.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return path


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", default="2026-12-01")
    ap.add_argument("--out", help="folder output Parquet; kosong = cuma cek 1 truk")
    a = ap.parse_args()
    day = dt.date.fromisoformat(a.day)
    if a.out:
        p = write_day(day, a.out)
        print(p, f"{p.stat().st_size / 2**20:.1f} MiB")
    else:
        rows = generate_pings("T001", day)
        moving = [x for x in rows if x["ignition_on"]]
        print(len(rows), "baris |", truck_route("T001"), "| jalan", round(len(moving) * PING_SECONDS / 3600, 2), "jam",
              "| jarak", round(rows[-1]["odometer_km"] - rows[0]["odometer_km"], 3), "km")
