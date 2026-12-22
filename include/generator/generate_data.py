"""Generate a daily batch of fake logistics data (stdlib only, deterministic per date).

Output: <out_dir>/<batch_date>/{customers,trucks,routes,shipments}.csv

Sengaja ada data "kotor" supaya layer silver ada kerjaannya:
  - shipment D-3..D muncul lagi dengan status terbaru (perlu dedupe ambil yang terakhir)
  - ~1% baris duplikat persis dalam satu batch
  - casing/spasi status & nama kota nggak konsisten
  - toll_cost kadang kosong (hanya di perjalanan yang membawa 1 shipment)
Shipment mengikuti telemetri (generator/telemetry.py): hanya di perjalanan arah berangkat, total berat <= kapasitas,
biaya perjalanan dibagi per porsi berat. Arah pulang jalan kosong.
  - beberapa customer ganti tier/kota/segment di tanggal tertentu (bahan SCD2)
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import random
from pathlib import Path

from generator.fleet import ROUTES  # noqa: F401  (dipakai juga lewat generate_data.ROUTES)

SEGMENTS = ["FMCG", "Automotive", "Retail", "Manufacturing", "E-commerce"]
TIER_RATE_PER_KM = {"A": 5500, "B": 6500, "C": 7500}  # IDR per km per trip
TRUCK_TYPES = [("CDD", 4), ("Fuso", 8), ("Tronton", 15), ("Wingbox", 20)]

DIESEL_PRICE = 6800        # IDR / liter
KM_PER_LITER = 3.0
DRIVER_ALLOWANCE_PER_HOUR = 75000


def _rng(*parts) -> random.Random:
    return random.Random("|".join(str(p) for p in parts))


def _messy(rng: random.Random, value: str, p: float = 0.05) -> str:
    """Kadang ubah casing / tambah spasi."""
    r = rng.random()
    if r < p:
        return value.lower()
    if r < 2 * p:
        return f" {value.upper()} "
    return value


# Perubahan atribut customer (SCD2): (customer_no, berlaku_mulai, kolom, nilai_baru)
CUSTOMER_CHANGES = [
    (5, dt.date(2026, 10, 15), "tier", "B"),
    (12, dt.date(2026, 11, 1), "city", "Jakarta"),
    (23, dt.date(2026, 11, 20), "segment", "E-commerce"),
    (31, dt.date(2026, 12, 5), "tier", "A"),
    (5, dt.date(2026, 12, 10), "tier", "A"),
]


def customer_attrs(i: int, as_of: dt.date) -> dict:
    """Segment, tier, dan kota customer ke-i yang berlaku pada tanggal as_of."""
    r = _rng("cust", i)
    attrs = {
        "segment": r.choice(SEGMENTS),
        "tier": r.choice("AABBC"),
        "city": r.choice(["Jakarta", "Surabaya", "Bekasi", "Semarang"]),
    }
    for no, since, col, val in sorted(CUSTOMER_CHANGES, key=lambda c: c[1]):
        if no == i and since <= as_of:
            attrs[col] = val
    return attrs


def master_customers(batch_date: dt.date) -> list[dict]:
    rows = []
    for i in range(1, 41):
        a = customer_attrs(i, batch_date)
        rows.append({
            "customer_id": f"C{i:03d}",
            "customer_name": f"PT Pelanggan {i:03d}",
            "segment": a["segment"],
            "tier": a["tier"],
            "city": _messy(_rng("cust-city", i, batch_date), a["city"]),
            "updated_at": f"{batch_date} 00:00:00",
        })
    return rows


def master_trucks(batch_date: dt.date) -> list[dict]:
    rows = []
    for i in range(1, 31):
        r = _rng("truck", i)
        ttype, cap = r.choice(TRUCK_TYPES)
        rows.append({
            "truck_id": f"T{i:03d}",
            "plate_no": f"B {9000 + i} {r.choice(['UA', 'UB', 'KX', 'TR'])}",
            "truck_type": ttype,
            "capacity_ton": str(cap),
            "year_built": str(r.randint(2012, 2024)),
            "updated_at": f"{batch_date} 00:00:00",
        })
    return rows


def master_routes(batch_date: dt.date) -> list[dict]:
    rows = []
    for rid, o, d, km, toll, hrs in ROUTES:
        r = _rng("route", rid, batch_date)
        rows.append({
            "route_id": rid,
            "origin_city": _messy(r, o),
            "destination_city": _messy(r, d),
            "distance_km": str(km),
            "toll_cost": str(toll),
            "base_hours": str(hrs),
            "updated_at": f"{batch_date} 00:00:00",
        })
    return rows


def truck_capacity_kg(truck_no: int) -> int:
    """Kapasitas truk ke-n, sama dengan master_trucks (undian pertama rng "truck")."""
    return _rng("truck", truck_no).choice(TRUCK_TYPES)[1] * 1000


def trip_shipments(truck_no: int, trip_day: dt.date) -> list[dict]:
    """Shipment yang diangkut satu perjalanan arah berangkat (nilai bersih, belum dikotori).

    Mengikuti telemetri: truk, rute, jam angkut & sampai diambil dari trip_window.
    Arah pulang jalan kosong, truk libur tidak membawa apa pun.
    Total berat <= kapasitas truk. Biaya perjalanan (BBM, tol, sopir) dibagi ke shipment menurut porsi berat,
    jadi jumlahnya sama persis dengan biaya satu perjalanan. Revenue juga: tarif satu perjalanan (TIER_RATE_PER_KM,
    per km per trip) dibagi per porsi berat, dengan tier customer masing-masing. Tanpa itu, 3 shipment di 1 truk membayar
    3x tarif trip sementara biayanya 1x, dan margin naik dari ±33% ke ±67%.
    Shipment batal tidak ikut diangkut dan tidak menanggung biaya.
    """
    from generator.telemetry import day_start, has_trip, trip_window

    truck_id = f"T{truck_no:03d}"
    if not has_trip(truck_id, trip_day) or day_start(truck_id, trip_day)[1] % 2:
        return []
    trip = trip_window(truck_id, trip_day)
    rid, _, _, km, toll, _ = next(x for x in ROUTES if x[0] == trip.route_id)
    r = _rng("load", truck_id, trip_day)

    n = r.choice([1, 1, 2, 2, 3, 4])
    cap = truck_capacity_kg(truck_no)
    load = cap * r.uniform(0.55, 1.0)
    parts = [r.uniform(1, 3) for _ in range(n)]
    weights = [max(300, int(load * p / sum(parts))) for p in parts]
    weights[-1] -= max(0, sum(weights) - cap)

    transit_h = (trip.arrive_at - trip.depart_at).total_seconds() / 3600
    trip_cost = {
        "fuel_cost": round(km / KM_PER_LITER * DIESEL_PRICE * r.uniform(0.95, 1.1)),
        "toll_cost": toll,
        "driver_cost": round(transit_h * DRIVER_ALLOWANCE_PER_HOUR),
    }

    rows = []
    cancelled_extra = r.random() < 0.07
    for k in range(n + cancelled_extra):
        cancelled = k == n
        weight = r.randint(500, cap) if cancelled else weights[k]
        load_kg = weight if cancelled else sum(weights)   # shipment batal dihitung seolah diangkut sendirian
        created_at = trip.depart_at - dt.timedelta(minutes=r.randint(3 * 60, 48 * 60))
        cust_no = r.randint(1, 40)
        tier = customer_attrs(cust_no, created_at.date())["tier"]  # tier yang berlaku saat order
        if cancelled:
            costs = {c: 0 for c in trip_cost}
        else:
            # porsi berat; shipment terakhir menampung sisa pembulatan
            costs = {c: (v - sum(int(v * w / sum(weights)) for w in weights[:-1]) if k == n - 1
                         else int(v * weight / sum(weights)))
                     for c, v in trip_cost.items()}
        rows.append({
            "shipment_id": f"SHP{trip_day:%Y%m%d}{truck_no:02d}{k + 1:02d}",
            "created_at": created_at,
            "customer_id": f"C{cust_no:03d}",
            "truck_id": truck_id,
            "route_id": rid,
            "weight_kg": weight,
            "cancelled": cancelled,
            "pickup_at": trip.depart_at,
            "delivered_at": trip.arrive_at,
            "revenue": round(km * TIER_RATE_PER_KM[tier] * (1 + load_kg / 40000) * weight / load_kg),
            "single_load": n == 1,
            **costs,
        })
    return rows


def _shipment_row(x: dict, as_of: dt.date) -> dict:
    """Satu shipment dengan status per akhir tanggal as_of, dalam bentuk CSV yang sengaja kotor."""
    as_of_end = dt.datetime.combine(as_of, dt.time(23, 0))
    if x["cancelled"]:
        status, updated = "CANCELLED", x["created_at"] + dt.timedelta(hours=1)
    elif x["delivered_at"] <= as_of_end:
        status, updated = "DELIVERED", x["delivered_at"]
    elif x["pickup_at"] <= as_of_end:
        status, updated = "IN_TRANSIT", x["pickup_at"]
    else:
        status, updated = "CREATED", x["created_at"]
    sid = x["shipment_id"]
    # toll kosong hanya di perjalanan 1 shipment, karena silver mengisinya dengan tarif tol penuh rute
    toll_blank = x["single_load"] and not x["cancelled"] and _rng("toll", sid).random() < 0.05
    return {
        "shipment_id": sid,
        "order_date": x["created_at"].date().isoformat(),
        "customer_id": x["customer_id"],
        "truck_id": x["truck_id"],
        "route_id": x["route_id"],
        "weight_kg": str(x["weight_kg"]),
        "status": _messy(_rng("st", sid, as_of), status),
        "pickup_at": x["pickup_at"].strftime("%Y-%m-%d %H:%M:%S"),
        "delivered_at": x["delivered_at"].strftime("%Y-%m-%d %H:%M:%S") if status == "DELIVERED" else "",
        "revenue": str(x["revenue"]),
        "fuel_cost": str(x["fuel_cost"]),
        "toll_cost": "" if toll_blank else str(x["toll_cost"]),
        "driver_cost": str(x["driver_cost"]),
        "status_updated_at": min(updated, as_of_end).strftime("%Y-%m-%d %H:%M:%S"),
    }


def shipments(batch_date: dt.date, lookback_days: int = 3) -> list[dict]:
    """Shipment yang di-order D-lookback..D dan sudah dibuat sebelum batch ditutup (D 23:00), status per D.

    Order dibuat 3–48 jam sebelum berangkat, jadi perjalanannya ada di D-lookback..D+2.
    """
    as_of_end = dt.datetime.combine(batch_date, dt.time(23, 0))
    first = batch_date - dt.timedelta(days=lookback_days)
    rows: list[dict] = []
    for d in range(-lookback_days, 3):
        trip_day = batch_date + dt.timedelta(days=d)
        for truck_no in range(1, 31):
            for x in trip_shipments(truck_no, trip_day):
                if first <= x["created_at"].date() and x["created_at"] <= as_of_end:
                    rows.append(_shipment_row(x, batch_date))
    dup_rng = _rng("dups", batch_date)
    rows += [dict(x) for x in dup_rng.sample(rows, k=max(1, len(rows) // 100))]
    dup_rng.shuffle(rows)
    return rows


def _write(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def generate_batch(batch_date: str, out_dir: str = "/opt/airflow/data/landing") -> dict[str, str]:
    d = dt.date.fromisoformat(batch_date)
    base = Path(out_dir) / batch_date
    datasets = {
        "customers": master_customers(d),
        "trucks": master_trucks(d),
        "routes": master_routes(d),
        "shipments": shipments(d),
    }
    paths = {}
    for name, rows in datasets.items():
        p = base / f"{name}.csv"
        _write(p, rows)
        paths[name] = str(p)
    return paths


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="YYYY-MM-DD")
    ap.add_argument("--out", default="./data/landing")
    a = ap.parse_args()
    for k, v in generate_batch(a.date, a.out).items():
        print(k, v)
