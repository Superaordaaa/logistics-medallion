"""Isi bronze BigQuery dengan batch yang sudah ada di landing tapi belum ada di sana.

  python -m migration.backfill --end 2026-12-15

Semua batch yang kurang digabung jadi satu load job per tabel (satu job per batch makan ±30 detik per hari data).
Urutan load nggak berpengaruh, karena silver memilih versi terbaru dari _batch_date. Aman diulang.
"""
from __future__ import annotations

import argparse
import os
import shutil
import tempfile
from pathlib import Path

from finops import bq_guard
from loader.load_bronze import _load_bigquery, _with_metadata

ENTITIES = ["customers", "trucks", "routes", "shipments"]


def loaded_batches(client, table: str) -> set[str]:
    from google.api_core.exceptions import NotFound

    ref = f"{client.project}.bronze.{table}"
    try:
        client.get_table(ref)
    except NotFound:
        return set()
    return {r[0] for r in bq_guard.run(client, f"SELECT DISTINCT _batch_date FROM `{ref}`")}


def backfill(landing_dir: str, end: str) -> None:
    client = bq_guard.get_client()
    landing = sorted(p.name for p in Path(landing_dir).iterdir() if p.is_dir() and p.name <= end)
    for entity in ENTITIES:
        table = f"raw_{entity}"
        missing = sorted(set(landing) - loaded_batches(client, table))
        if not missing:
            print(f"bronze.{table}: sudah lengkap")
            continue
        fd, merged = tempfile.mkstemp(suffix=".csv")
        cols = None
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as out:
                for batch in missing:
                    tmp, batch_cols = _with_metadata(str(Path(landing_dir) / batch / f"{entity}.csv"), batch)
                    try:
                        if cols not in (None, batch_cols):
                            raise ValueError(f"{entity} {batch}: kolom beda dari batch lain")
                        with open(tmp, encoding="utf-8", newline="") as f:
                            header = f.readline()
                            if cols is None:
                                out.write(header)
                            shutil.copyfileobj(f, out)
                        cols = batch_cols
                    finally:
                        os.unlink(tmp)
            n = _load_bigquery(merged, table, cols)
        finally:
            os.unlink(merged)
        print(f"bronze.{table}: +{n} baris dari {len(missing)} batch")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Backfill bronze BigQuery dari landing")
    p.add_argument("--landing", default="/opt/airflow/data/landing")
    p.add_argument("--end", required=True, help="batch terakhir, YYYY-MM-DD")
    a = p.parse_args()
    backfill(a.landing, a.end)
