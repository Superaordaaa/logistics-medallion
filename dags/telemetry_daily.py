"""Telemetri GPS harian (Fase 5a): generate ping satu hari -> Spark telemetry_daily (+ cek kunci jawaban)
-> bronze.raw_truck_daily di tiap target DWH_TARGETS (sama seperti DAG logistics_medallion).

Spark tidak dipasang di image Airflow. DockerOperator menyalakan container apache/spark lewat daemon Docker
host, persis seperti `docker compose --profile spark run`, lalu container dibuang setelah selesai.
Karena yang me-mount folder adalah daemon host, path sumbernya pakai HOST_PROJECT_DIR (path laptop).
"""
from __future__ import annotations

import datetime as dt
import os

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

from generator.telemetry import write_day
from loader.load_telemetry import load_truck_daily

HOST_DIR = os.getenv("HOST_PROJECT_DIR", "")
TARGETS = [t.strip() for t in (os.getenv("DWH_TARGETS") or os.getenv("DWH_TARGET", "local")).split(",")]
SPARK_IMAGE = "apache/spark:3.5.3-python3"   # sama dengan service `spark` di docker-compose.yml
# Tanggal WIB awal interval, sama seperti DAG logistics_medallion: run 05:00 WIB memproses hari kemarin
BATCH_DATE = "{{ data_interval_start.in_timezone('Asia/Jakarta').strftime('%Y-%m-%d') }}"


def generate_telemetry(batch_date: str) -> str:
    if not HOST_DIR:
        raise RuntimeError("HOST_PROJECT_DIR kosong: isi path repo di laptop di .env (lihat .env.example)")
    return str(write_day(dt.date.fromisoformat(batch_date), "/opt/airflow/data/telemetry"))


def host(path: str) -> str:
    """Path di laptop. Airflow jalan di Linux, jadi os.path.join tidak paham pemisah Windows (\\)."""
    sep = "\\" if "\\" in HOST_DIR else "/"
    return HOST_DIR.rstrip("\\/") + sep + path


with DAG(
    dag_id="telemetry_daily",
    start_date=pendulum.datetime(2026, 12, 17, tz="Asia/Jakarta"),   # telemetri s.d. 16 Des sudah di-backfill manual
    schedule="0 5 * * *",
    catchup=True,
    max_active_runs=1,          # satu container Spark sekaligus: RAM laptop
    default_args={"retries": 1, "retry_delay": pendulum.duration(minutes=2)},
    tags=["portfolio", "spark"],
) as dag:

    generate = PythonOperator(
        task_id="generate_telemetry",
        python_callable=generate_telemetry,
        op_kwargs={"batch_date": BATCH_DATE},
    )

    spark_daily = DockerOperator(
        task_id="spark_telemetry_daily",
        image=SPARK_IMAGE,
        command=(
            "/opt/spark/bin/spark-submit --master local[4] --driver-memory 3g "
            f"/opt/spark-jobs/telemetry_daily.py --start {BATCH_DATE} --check"
        ),
        environment={"PYTHONPATH": "/opt/include"},
        mounts=[
            Mount(source=host("data"), target="/opt/data", type="bind"),
            Mount(source=host("spark"), target="/opt/spark-jobs", type="bind", read_only=True),
            Mount(source=host("include"), target="/opt/include", type="bind", read_only=True),
        ],
        docker_url="unix://var/run/docker.sock",
        # network_mode="none" tidak bisa: Spark (juga local mode) gagal start kalau nama host-nya tidak ter-resolve
        mem_limit="4g",             # driver 3g + overhead JVM
        mount_tmp_dir=False,        # default-nya me-mount /tmp Airflow ke container: gagal di Docker Desktop
        auto_remove="success",      # container gagal dibiarkan untuk dilihat lognya (`docker logs`)
    )

    generate >> spark_daily >> [
        PythonOperator(
            task_id=f"bronze_truck_daily_{target}",
            python_callable=load_truck_daily,
            op_kwargs={"start": BATCH_DATE, "target": target},
        )
        for target in TARGETS
    ]
