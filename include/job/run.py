"""Entrypoint container job Fase 6 (Cloud Run Jobs). Satu image, satu langkah per eksekusi:

  python -m job.run generate --date 2026-12-21
  python -m job.run load     --date 2026-12-21 --target bq
  python -m job.run dbt      --target bq

Workflows (cloud) dan Airflow (lokal) memanggil langkah yang sama; logikanya tetap di generator/loader/dbt.
Tanpa --date: kemarin menurut WIB (batch harian ditutup tengah malam).
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
import sys
from zoneinfo import ZoneInfo

ENTITIES = ["customers", "trucks", "routes", "shipments"]
DBT_DIR = os.getenv("DBT_PROJECT_DIR", "/app/dbt/logistics_dwh")


def default_batch_date(now: dt.datetime | None = None) -> str:
    now = now or dt.datetime.now(ZoneInfo("Asia/Jakarta"))
    return (now.astimezone(ZoneInfo("Asia/Jakarta")).date() - dt.timedelta(days=1)).isoformat()


def generate(batch_date: str, landing: str) -> None:
    from generator.generate_data import generate_batch

    for name, path in generate_batch(batch_date, landing).items():
        print(f"{name}: {path}")


def load(batch_date: str, landing: str, target: str) -> None:
    from loader.load_bronze import load_file

    for entity in ENTITIES:
        load_file(entity, batch_date, landing_dir=landing, target=target)


def dbt_build(target: str, extra: list[str]) -> int:
    cmd = ["dbt", "build", "--profiles-dir", DBT_DIR, "--project-dir", DBT_DIR, "--target", target, *extra]
    print("+", " ".join(cmd), flush=True)
    return subprocess.call(cmd)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=["generate", "load", "dbt"])
    ap.add_argument("--date", help="YYYY-MM-DD, default kemarin (WIB)")
    ap.add_argument("--landing", default=os.getenv("LANDING_DIR", "/data/landing"))
    ap.add_argument("--target", default=os.getenv("DWH_TARGET", "bq"), choices=["local", "bq"])
    a, extra = ap.parse_known_args(argv)
    batch_date = a.date or default_batch_date()
    if a.step == "generate":
        generate(batch_date, a.landing)
    elif a.step == "load":
        load(batch_date, a.landing, a.target)
    else:
        return dbt_build(a.target, extra)
    return 0


if __name__ == "__main__":
    sys.exit(main())
