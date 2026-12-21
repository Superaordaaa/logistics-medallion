"""Cocokkan gold di Postgres dan BigQuery, baris per baris.

  python -m migration.reconcile      # exit 1 kalau ada yang beda

Tiap baris dicari pasangannya lewat key, lalu semua kolom dibandingkan (kecuali metadata load).
md5 seperti di scripts/gold_fingerprint.sql nggak dipakai karena format angka & waktu dua engine beda.
Semua baris ditarik ke memori: cukup untuk puluhan ribu baris, ganti ke agregat per hari kalau sudah jutaan.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from decimal import Decimal

from finops import bq_guard

KEYS = {
    "dim_customer": ["customer_id"],
    "dim_customer_history": ["customer_version_id"],
    "dim_date": ["date_day"],
    "dim_route": ["route_id"],
    "dim_truck": ["truck_id"],
    "fct_shipment": ["shipment_id"],
    "mart_direct_margin_daily": ["order_date", "segment", "tier", "route_name"],
    "fct_truck_utilization": ["activity_date", "truck_id"],
    "mart_truck_live_status": ["truck_id"],
}
IGNORED = {"_loaded_at"}  # waktu load memang beda di tiap target
BRONZE = ["raw_customers", "raw_trucks", "raw_routes", "raw_shipments", "raw_truck_daily", "raw_truck_window_5m"]


class ReconciliationError(RuntimeError):
    pass


def normalize(value):
    """Samakan tipe: float -> Decimal, timestamp ber-timezone -> UTC tanpa timezone."""
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dt.datetime) and value.tzinfo:
        return value.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return value


def compare(table: str, columns: list[str], keys: list[str], pg_rows, bq_rows) -> list[str]:
    """Daftar perbedaan. Kosong = identik."""
    key_idx = [columns.index(k) for k in keys]

    def index(rows, side):
        out = {}
        for row in rows:
            row = tuple(normalize(v) for v in row)
            key = tuple(row[i] for i in key_idx)
            if key in out:
                raise ReconciliationError(f"{table}: key {key} dobel di {side}")
            out[key] = row
        return out

    pg, bq = index(pg_rows, "Postgres"), index(bq_rows, "BigQuery")
    diffs = [f"{table} {k}: cuma ada di Postgres" for k in pg if k not in bq]
    diffs += [f"{table} {k}: cuma ada di BigQuery" for k in bq if k not in pg]
    for key in pg.keys() & bq.keys():
        for col, a, b in zip(columns, pg[key], bq[key]):
            if a != b:
                diffs.append(f"{table} {key} {col}: Postgres {a!r}, BigQuery {b!r}")
    return diffs


def _pg_columns(cur, table: str) -> list[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'gold' AND table_name = %s ORDER BY ordinal_position", (table,))
    return [r[0] for r in cur.fetchall() if r[0] not in IGNORED]


def reconcile() -> dict[str, int]:
    """Kembalikan jumlah baris per tabel yang cocok, atau raise ReconciliationError."""
    import psycopg2

    client = bq_guard.get_client()
    conn = psycopg2.connect(
        host=os.getenv("DWH_PG_HOST", "postgres"),
        port=int(os.getenv("DWH_PG_PORT", "5432")),
        dbname=os.getenv("DWH_PG_DB", "dwh"),
        user=os.getenv("DWH_PG_USER", "dwh"),
        password=os.getenv("DWH_PG_PASSWORD", "dwh"),
    )
    counts, diffs = {}, []
    try:
        with conn.cursor() as cur:
            # Batch harus sama dulu. Jumlah baris bronze boleh beda: append-only, re-run menambah baris.
            for table in BRONZE:
                cur.execute(f"SELECT DISTINCT _batch_date FROM bronze.{table}")
                pg = {r[0] for r in cur.fetchall()}
                sql = f"SELECT DISTINCT _batch_date FROM `{client.project}.bronze.{table}`"
                bq = {r[0] for r in bq_guard.run(client, sql)}
                if pg != bq:
                    raise ReconciliationError(
                        f"bronze.{table}: batch beda. Cuma di Postgres: {sorted(pg - bq)}, "
                        f"cuma di BigQuery: {sorted(bq - pg)}")

            for table, keys in KEYS.items():
                columns = _pg_columns(cur, table)
                ref = f"{client.project}.gold.{table}"
                bq_columns = {f.name for f in client.get_table(ref).schema} - IGNORED
                if set(columns) != bq_columns:
                    diffs.append(f"{table}: kolom beda {sorted(set(columns) ^ bq_columns)}")
                    continue
                col_list = ", ".join(columns)
                cur.execute(f"SELECT {col_list} FROM gold.{table}")
                pg_rows = cur.fetchall()
                bq_rows = [r.values() for r in bq_guard.run(client, f"SELECT {col_list} FROM `{ref}`")]
                found = compare(table, columns, keys, pg_rows, bq_rows)
                print(f"{'BEDA ' if found else 'cocok'} gold.{table}: "
                      f"Postgres {len(pg_rows)} baris, BigQuery {len(bq_rows)} baris, {len(found)} perbedaan")
                counts[table] = len(pg_rows)
                diffs += found
    finally:
        conn.close()
    if not counts.get("fct_shipment"):
        diffs.append("fct_shipment kosong, tidak ada yang bisa dicocokkan")
    if diffs:
        raise ReconciliationError(f"{len(diffs)} perbedaan, contoh:\n" + "\n".join(diffs[:20]))
    return counts


if __name__ == "__main__":
    try:
        reconcile()
    except ReconciliationError as e:
        print(e, file=sys.stderr)
        sys.exit(1)
