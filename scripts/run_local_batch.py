"""Generate + load bronze untuk satu atau beberapa tanggal, tanpa Airflow.

Dipakai di CI dan buat backfill cepat:
  python scripts/run_local_batch.py --start 2026-09-01 --end 2026-11-30
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "include"))

from generator.generate_data import generate_batch  # noqa: E402
from loader.load_bronze import load_file  # noqa: E402

ENTITIES = ["customers", "trucks", "routes", "shipments"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", help="default = start")
    ap.add_argument("--landing", default="./data/landing")
    ap.add_argument("--target", choices=["local", "bq"], help="default = env DWH_TARGET")
    a = ap.parse_args()

    d = dt.date.fromisoformat(a.start)
    end = dt.date.fromisoformat(a.end or a.start)
    while d <= end:
        generate_batch(d.isoformat(), a.landing)
        for e in ENTITIES:
            load_file(e, d.isoformat(), landing_dir=a.landing, target=a.target)
        d += dt.timedelta(days=1)


if __name__ == "__main__":
    main()
