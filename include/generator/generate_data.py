"""Generate a daily batch of fake logistics data (stdlib only, deterministic per date).

Output: <out_dir>/<batch_date>/{customers,trucks,routes,shipments}.csv

Sengaja ada data "kotor" supaya layer silver ada kerjaannya:
  - shipment D-3..D muncul lagi dengan status terbaru (perlu dedupe ambil yang terakhir)
  - ~1% baris duplikat persis dalam satu batch
  - casing/spasi status & nama kota nggak konsisten
  - toll_cost kadang kosong
  - beberapa customer ganti tier/kota/segment di tanggal tertentu (bahan SCD2)
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import random
from pathlib import Path

SEGMENTS = ["FMCG", "Automotive", "Retail", "Manufacturing", "E-commerce"]
TIER_RATE_PER_KM = {"A": 5500, "B": 6500, "C": 7500}  # IDR per km per trip
TRUCK_TYPES = [("CDD", 4), ("Fuso", 8), ("Tronton", 15), ("Wingbox", 20)]

# route_id, origin, destination, distance_km, toll_idr, base_hours
ROUTES = [
    ("R01", "Jakarta", "Surabaya", 780, 950000, 14),
    ("R02", "Jakarta", "Bandung", 150, 180000, 4),
    ("R03", "Jakarta", "Semarang", 450, 520000, 8),
    ("R04", "Jakarta", "Yogyakarta", 560, 610000, 10),
    ("R05", "Surabaya", "Malang", 95, 60000, 2.5),
    ("R06", "Jakarta", "Merak", 120, 110000, 3),
    ("R07", "Cikarang", "Cirebon", 190, 230000, 4),
    ("R08", "Semarang", "Solo", 100, 90000, 2),
]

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


def _shipments_for_order_date(order_date: dt.date, as_of: dt.date) -> list[dict]:
    """Shipment yang di-order di order_date, dengan status per tanggal as_of."""
    r = _rng("ship", order_date)
    as_of_end = dt.datetime.combine(as_of, dt.time(23, 0))
    rows = []
    for i in range(1, r.randint(150, 250) + 1):
        rid, _, _, km, toll, base_hrs = r.choice(ROUTES)
        cust_id = f"C{r.randint(1, 40):03d}"
        tier = customer_attrs(int(cust_id[1:]), order_date)["tier"]  # tier yang berlaku saat order
        truck_id = f"T{r.randint(1, 30):03d}"
        weight_kg = r.randint(500, 18000)

        pickup_at = dt.datetime.combine(order_date, dt.time(r.randint(6, 20), r.choice([0, 15, 30, 45])))
        transit_h = base_hrs * r.uniform(0.9, 1.5)
        delivered_at = pickup_at + dt.timedelta(hours=transit_h)
        cancelled = r.random() < 0.03

        revenue = round(km * TIER_RATE_PER_KM[tier] * (1 + weight_kg / 40000))
        fuel_cost = round(km / KM_PER_LITER * DIESEL_PRICE * r.uniform(0.95, 1.1))
        driver_cost = round(transit_h * DRIVER_ALLOWANCE_PER_HOUR)

        if cancelled:
            status, updated, delivered_str = "CANCELLED", pickup_at - dt.timedelta(hours=2), ""
        elif delivered_at <= as_of_end:
            status, updated, delivered_str = "DELIVERED", delivered_at, delivered_at.strftime("%Y-%m-%d %H:%M:%S")
        elif pickup_at <= as_of_end:
            status, updated, delivered_str = "IN_TRANSIT", pickup_at, ""
        else:
            status, updated, delivered_str = "CREATED", pickup_at - dt.timedelta(hours=3), ""

        rows.append({
            "shipment_id": f"SHP{order_date:%Y%m%d}{i:04d}",
            "order_date": order_date.isoformat(),
            "customer_id": cust_id,
            "truck_id": truck_id,
            "route_id": rid,
            "weight_kg": str(weight_kg),
            "status": _messy(_rng("st", order_date, i, as_of), status),
            "pickup_at": pickup_at.strftime("%Y-%m-%d %H:%M:%S"),
            "delivered_at": delivered_str,
            "revenue": str(revenue),
            "fuel_cost": str(fuel_cost),
            "toll_cost": "" if _rng("toll", order_date, i).random() < 0.02 else str(toll),
            "driver_cost": str(driver_cost),
            "status_updated_at": min(updated, as_of_end).strftime("%Y-%m-%d %H:%M:%S"),
        })
    return rows


def shipments(batch_date: dt.date, lookback_days: int = 3) -> list[dict]:
    rows: list[dict] = []
    for back in range(lookback_days, -1, -1):
        rows += _shipments_for_order_date(batch_date - dt.timedelta(days=back), batch_date)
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
