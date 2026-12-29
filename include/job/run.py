"""Entrypoint container job Fase 6 (Cloud Run Jobs). Satu image, satu langkah per eksekusi:

  python -m job.run generate --date 2026-12-21
  python -m job.run load     --date 2026-12-21 --target bq
  python -m job.run dbt      --target bq
  python -m job.run telemetry-generate --date 2026-12-21   # ping GPS kotor + kunci jawaban → TELEMETRY_DIR
  python -m job.run telemetry-load     --date 2026-12-21   # output Spark (TELEMETRY_DAILY_DIR) → bronze.raw_truck_daily

  python -m job.run stream-produce --date 2026-12-21 --start 05:00 --end 07:00   # event truk → topic Pub/Sub
  python -m job.run stream-pull                                                # subscription → NDJSON di GCS
  python -m job.run stream-load                                                # window 5 menit (Spark) → bronze

Di GCP, Spark telemetry_daily dan stream_truck_events sendiri jalan di Dataproc Serverless (dipanggil Workflows di antara dua langkah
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


def stream_produce(batch_date: str, start: str, end: str, topic: str) -> None:
    from streaming.pubsub import publish

    n = publish(dt.date.fromisoformat(batch_date), dt.time.fromisoformat(start), dt.time.fromisoformat(end), topic)
    print(f"{n} event ke {topic} ({batch_date} {start}-{end})")


def stream_pull(subscription: str, raw_dir: str) -> None:
    from streaming.pubsub import pull_to_files

    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S")
    n, files = pull_to_files(subscription, raw_dir, run_id)
    print(f"{n} pesan dari {subscription} → {files} file di {raw_dir}")


def stream_load(sink_dir: str, target: str) -> None:
    """Sink Spark (Parquet + log _spark_metadata) diunduh utuh, lalu loader biasa: file yang sudah ada di
    _source_file bronze dilewati, jadi aman diulang walau container Cloud Run selalu mulai kosong."""
    from loader.load_truck_windows import load_truck_windows

    if not landing_mod.is_gcs(sink_dir):
        load_truck_windows(target, sink_dir=sink_dir)
        return
    with tempfile.TemporaryDirectory() as tmp:
        local = f"{tmp}/truck_window_5m"
        landing_mod.download_prefix(sink_dir, local)
        load_truck_windows(target, sink_dir=local)


def dbt_build(target: str, extra: list[str]) -> int:
    cmd = ["dbt", "build", "--profiles-dir", DBT_DIR, "--project-dir", DBT_DIR, "--target", target, *extra]
    print("+", " ".join(cmd), flush=True)
    return subprocess.call(cmd)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=["generate", "load", "dbt", "telemetry-generate", "telemetry-load",
                                     "stream-produce", "stream-pull", "stream-load"])
    ap.add_argument("--date", help="YYYY-MM-DD, default kemarin (WIB)")
    ap.add_argument("--landing", default=os.getenv("LANDING_DIR", "/data/landing"), help="folder lokal atau gs://bucket/prefix")
    ap.add_argument("--target", default=os.getenv("DWH_TARGET", "bq"), choices=["local", "bq"])
    ap.add_argument("--telemetry", default=os.getenv("TELEMETRY_DIR", "/data/telemetry"),
                    help="input Spark: <dir>/pings & <dir>/truth (lokal atau gs://)")
    ap.add_argument("--telemetry-daily", default=os.getenv("TELEMETRY_DAILY_DIR", "/data/telemetry_daily"),
                    help="output Spark telemetry_daily: <dir>/dt=YYYY-MM-DD/*.parquet")
    ap.add_argument("--start", default="05:00", help="stream-produce: jam awal event_ts")
    ap.add_argument("--end", default="07:00", help="stream-produce: jam akhir event_ts (eksklusif)")
    ap.add_argument("--topic", default=os.getenv("PUBSUB_TOPIC"), help="projects/<p>/topics/<t>")
    ap.add_argument("--subscription", default=os.getenv("PUBSUB_SUBSCRIPTION"), help="projects/<p>/subscriptions/<s>")
    ap.add_argument("--stream-raw", default=os.getenv("STREAM_RAW_DIR", "/data/stream/raw"))
    ap.add_argument("--stream-sink", default=os.getenv("STREAM_SINK_DIR", "/data/stream/truck_window_5m"))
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
    elif a.step == "stream-produce":
        stream_produce(batch_date, a.start, a.end, a.topic)
    elif a.step == "stream-pull":
        stream_pull(a.subscription, a.stream_raw)
    elif a.step == "stream-load":
        stream_load(a.stream_sink, a.target)
    else:
        return dbt_build(a.target, extra)
    return 0


if __name__ == "__main__":
    sys.exit(main())
