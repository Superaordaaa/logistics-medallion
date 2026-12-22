"""Tiap jam: hasil stream (window 5 menit per truk) → bronze → dbt live status, hanya kalau ada file baru.

Aturan FinOps (docs/finops.md, "Dampak streaming"): maksimal per jam, dan lewati dbt kalau tidak ada data baru.
- Loader memakai state lokal: jam tanpa stream tidak bertanya ke bronze, jadi tidak memakan query BigQuery.
- ShortCircuit: 0 baris baru → task dbt di-skip.
Stream-nya sendiri (producer + Spark) tetap dinyalakan manual; DAG ini cuma memindahkan hasilnya.
"""
from __future__ import annotations

import os

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator

from loader.load_truck_windows import load_truck_windows

TARGETS = [t.strip() for t in (os.getenv("DWH_TARGETS") or os.getenv("DWH_TARGET", "local")).split(",")]
DBT_DIR = "/opt/airflow/dbt/logistics_dwh"
DBT_BIN = "/opt/dbt_venv/bin/dbt"
STATE_DIR = "/opt/airflow/data/streaming/_loader_state"

with DAG(
    dag_id="truck_stream_hourly",
    start_date=pendulum.datetime(2026, 12, 22, tz="Asia/Jakarta"),
    schedule="45 * * * *",        # menit 45: tidak bentrok dengan DAG harian 05:00 / 06:00 / 07:00
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": pendulum.duration(minutes=2)},
    tags=["portfolio", "streaming"],
) as dag:
    for target in TARGETS:
        load = ShortCircuitOperator(
            task_id=f"load_windows_{target}",
            python_callable=load_truck_windows,
            op_kwargs={"target": target, "state_dir": STATE_DIR},
        )
        # target-path sendiri: jangan berbagi folder target/ dengan dbt build harian
        dbt = BashOperator(
            task_id=f"dbt_live_status_{target}",
            bash_command=(
                f"cd {DBT_DIR} && {DBT_BIN} build --select stg_truck_window_5m+ --profiles-dir {DBT_DIR} "
                f"--target {target} --target-path target/{target}_stream"
            ),
            append_env=True,
        )
        load >> dbt
