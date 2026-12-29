"""Entrypoint container job Fase 6 (Cloud Run Jobs). Satu image, satu langkah per eksekusi:

  python -m job.run generate --date 2026-12-21
  python -m job.run load     --date 2026-12-21 --target bq
  python -m job.run dbt      --target bq
  python -m job.run telemetry-generate --date 2026-12-21   # ping GPS kotor + kunci jawaban → TELEMETRY_DIR
  python -m job.run telemetry-load     --date 2026-12-21   # output Spark (TELEMETRY_DAILY_DIR) → bronze.raw_truck_daily

Di GCP, Spark telemetry_daily sendiri jalan di Dataproc Serverless (dipanggil Workflows di antara dua langkah
telemetri di atas). Image ini tidak berisi Spark.

--landing (atau env LANDING_DIR) boleh folder lokal atau gs://bucket/prefix (job/landing.py).

Workflows (cloud) dan Airflow (lokal) memanggil langkah yang sama; logikanya tetap di generator/loader/dbt.
Tanpa --date: kemarin menurut WIB (batch harian ditutup tengah malam).
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
import sys
import tempfile
from zoneinfo import ZoneInfo

from job import landing as landing_mod

ENTITIES = ["customers", "trucks", "routes", "shipments"]
DBT_DIR = os.getenv("DBT_PROJECT_DIR", "/app/dbt/logistics_dwh")


def default_batch_date(now: dt.datetime | None = None) -> str:
    now = now or dt.datetime.now(ZoneInfo("Asia/Jakarta"))
    return (now.astimezone(ZoneInfo("Asia/Jakarta")).date() - dt.timedelta(days=1)).isoformat()


def generate(batch_date: str, landing: str) -> None:
    from generator.generate_data import generate_batch

    if not landing_mod.is_gcs(landing):
        for name, path in generate_batch(batch_date, landing).items():
            print(f"{name}: {path}")
        return
    with tempfile.TemporaryDirectory() as tmp:
        generate_batch(batch_date, tmp)
        for uri in landing_mod.upload_batch(tmp, batch_date, landing):
            print(uri)


def load(batch_date: str, landing: str, target: str) -> None:
    from loader.load_bronze import load_file

    with tempfile.TemporaryDirectory() as tmp:
        local = landing_mod.download_batch(landing, batch_date, tmp, ENTITIES) if landing_mod.is_gcs(landing) else landing
        for entity in ENTITIES:
            load_file(entity, batch_date, landing_dir=local, target=target)


def telemetry_generate(batch_date: str, telemetry_dir: str) -> None:
    from generator.telemetry import write_day

    day = dt.date.fromisoformat(batch_date)
    if not landing_mod.is_gcs(telemetry_dir):
        print(write_day(day, telemetry_dir))
        return
    with tempfile.TemporaryDirectory() as tmp:
        write_day(day, tmp)
        for uri in landing_mod.upload_dir(tmp, telemetry_dir):
            print(uri)


def telemetry_load(batch_date: str, daily_dir: str, target: str) -> None:
    from loader.load_telemetry import load_truck_daily

    if not landing_mod.is_gcs(daily_dir):
        load_truck_daily(batch_date, None, target, daily_dir=daily_dir)
        return
    with tempfile.TemporaryDirectory() as tmp:
        if not landing_mod.download_prefix(f"{daily_dir.rstrip('/')}/dt={batch_date}", f"{tmp}/dt={batch_date}"):
            raise FileNotFoundError(f"{daily_dir}/dt={batch_date} kosong (Spark telemetry_daily belum jalan?)")
        load_truck_daily(batch_date, None, target, daily_dir=tmp)


def dbt_build(target: str, extra: list[str]) -> int:
    cmd = ["dbt", "build", "--profiles-dir", DBT_DIR, "--project-dir", DBT_DIR, "--target", target, *extra]
    print("+", " ".join(cmd), flush=True)
    return subprocess.call(cmd)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=["generate", "load", "dbt", "telemetry-generate", "telemetry-load"])
    ap.add_argument("--date", help="YYYY-MM-DD, default kemarin (WIB)")
    ap.add_argument("--landing", default=os.getenv("LANDING_DIR", "/data/landing"), help="folder lokal atau gs://bucket/prefix")
    ap.add_argument("--target", default=os.getenv("DWH_TARGET", "bq"), choices=["local", "bq"])
    ap.add_argument("--telemetry", default=os.getenv("TELEMETRY_DIR", "/data/telemetry"),
                    help="input Spark: <dir>/pings & <dir>/truth (lokal atau gs://)")
    ap.add_argument("--telemetry-daily", default=os.getenv("TELEMETRY_DAILY_DIR", "/data/telemetry_daily"),
                    help="output Spark telemetry_daily: <dir>/dt=YYYY-MM-DD/*.parquet")
    a, extra = ap.parse_known_args(argv)
    batch_date = a.date or default_batch_date()
    if a.step == "generate":
        generate(batch_date, a.landing)
    elif a.step == "load":
        load(batch_date, a.landing, a.target)
    elif a.step == "telemetry-generate":
        telemetry_generate(batch_date, a.telemetry)
    elif a.step == "telemetry-load":
        telemetry_load(batch_date, a.telemetry_daily, a.target)
    else:
        return dbt_build(a.target, extra)
    return 0


if __name__ == "__main__":
    sys.exit(main())
