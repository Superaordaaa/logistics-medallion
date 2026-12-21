"""Load ringkasan telemetri harian (output Spark telemetry_daily, Parquet) ke bronze.raw_truck_daily.

Aturan sama dengan load_bronze (ADR-0001): append-only, semua kolom teks + _batch_date, _loaded_at, _source_file.
_batch_date = tanggal telemetri (dt). Rentang tanggal dimuat dalam satu load, jadi backfill = 1 load job BigQuery.

  python -m loader.load_telemetry 2026-06-18 2026-12-20 --target bq
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import tempfile
from pathlib import Path

from loader.load_bronze import META_COLS, _load_bigquery, _load_postgres

TABLE = "raw_truck_daily"
DAILY_DIR = "/opt/airflow/data/telemetry_daily"


def _days(start: str, end: str | None) -> list[str]:
    a, b = dt.date.fromisoformat(start), dt.date.fromisoformat(end or start)
    return [str(a + dt.timedelta(days=i)) for i in range((b - a).days + 1)]


def to_csv(start: str, end: str | None = None, daily_dir: str = DAILY_DIR) -> tuple[str, list[str], int]:
    """Gabungkan Parquet dt=start..end jadi satu CSV teks + metadata. Tanggal yang foldernya tidak ada → error,
    supaya hari yang belum diproses Spark tidak diam-diam terlewat."""
    import pyarrow.parquet as pq

    loaded_at = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    tmp = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, newline="", encoding="utf-8")
    cols, n = None, 0
    with tmp:
        w = csv.writer(tmp)
        for day in _days(start, end):
            files = sorted(Path(daily_dir, f"dt={day}").glob("*.parquet"))
            if not files:
                raise FileNotFoundError(f"tidak ada output telemetry_daily untuk {day} di {daily_dir}")
            for f in files:
                table = pq.read_table(f)
                if cols is None:
                    cols = ["dt"] + table.column_names + META_COLS
                    w.writerow(cols)
                source = f"telemetry_daily/dt={day}/{f.name}"
                for row in table.to_pylist():
                    w.writerow([day] + ["" if v is None else str(v) for v in row.values()]
                               + [day, loaded_at, source])
                    n += 1
    return tmp.name, cols, n


def load_truck_daily(start: str, end: str | None = None, target: str | None = None,
                     daily_dir: str = DAILY_DIR) -> int:
    target = target or os.getenv("DWH_TARGET", "local")
    path, cols, n = to_csv(start, end, daily_dir)
    try:
        if target == "local":
            loaded = _load_postgres(path, TABLE, cols)
        elif target == "bq":
            loaded = _load_bigquery(path, TABLE, cols)
        else:
            raise ValueError(f"DWH_TARGET tidak dikenal: {target}")
    finally:
        os.unlink(path)
    if loaded != n:
        raise RuntimeError(f"[{target}] bronze.{TABLE}: {n} baris dibaca, {loaded} termuat")
    print(f"[{target}] bronze.{TABLE} +{loaded} rows ({start}..{end or start})")
    return loaded


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("start")
    ap.add_argument("end", nargs="?")
    ap.add_argument("--target", choices=["local", "bq"])
    ap.add_argument("--daily-dir", default=DAILY_DIR)
    a = ap.parse_args()
    load_truck_daily(a.start, a.end, a.target, a.daily_dir)
