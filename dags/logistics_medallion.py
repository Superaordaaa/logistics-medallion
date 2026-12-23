"""Daily batch: generate -> bronze -> dbt build (silver + gold) -> SLA gold + source freshness -> alert Telegram.

Target ditentukan env DWH_TARGETS di .env (kosong = DWH_TARGET):
  local      Postgres saja
  local,bq   jalan paralel selama migrasi, lalu gold keduanya dicocokkan (task reconcile)
  bq         BigQuery saja
"""
from __future__ import annotations

import os

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.task_group import TaskGroup

from generator.generate_data import generate_batch
from loader.load_bronze import load_file
from migration.reconcile import reconcile
from monitoring.freshness import check as freshness_alert
from monitoring.table_sla import check as table_sla

ENTITIES = ["customers", "trucks", "routes", "shipments"]
TARGETS = [t.strip() for t in (os.getenv("DWH_TARGETS") or os.getenv("DWH_TARGET", "local")).split(",")]
DBT_DIR = "/opt/airflow/dbt/logistics_dwh"
DBT_BIN = "/opt/dbt_venv/bin/dbt"
# ds = tanggal UTC; jadwal 06:00 WIB = 23:00 UTC hari sebelumnya, jadi pakai tanggal WIB awal interval
BATCH_DATE = "{{ data_interval_start.in_timezone('Asia/Jakarta').strftime('%Y-%m-%d') }}"


def build_target(target: str, upstream: PythonOperator, telemetry: ExternalTaskSensor) -> BashOperator:
    """Load bronze lalu dbt build untuk satu target. Return task terakhirnya."""
    loads = [
        PythonOperator(
            task_id=f"bronze_{e}",
            python_callable=load_file,
            op_kwargs={"entity": e, "batch_date": BATCH_DATE, "target": target},
        )
        for e in ENTITIES
    ]
    # target-path dipisah: dua dbt build yang jalan bareng nggak boleh berbagi folder target/
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} build --profiles-dir {DBT_DIR} "
            f"--target {target} --target-path target/{target}"
        ),
        append_env=True,
        # none_failed: sensor telemetri yang di-skip (soft_fail) tidak menghentikan build; bronze yang gagal tetap menghentikan
        trigger_rule="none_failed",
    )
    # freshness gagal (error) = task merah; alert tetap dikirim lewat trigger_rule all_done
    freshness = BashOperator(
        task_id="source_freshness",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} source freshness --profiles-dir {DBT_DIR} "
            f"--target {target} --target-path target/{target}"
        ),
        append_env=True,
        retries=0,
    )
    alert = PythonOperator(
        task_id="freshness_alert",
        python_callable=freshness_alert,
        op_kwargs={"target_dir": f"{DBT_DIR}/target/{target}", "target": target},
        trigger_rule="all_done",
    )
    # SLA data gold: baca run_results.json dbt build barusan (status + jam selesai per model), 0 query ke warehouse.
    # Harus langsung setelah dbt_build: perintah dbt lain (docs generate) menimpa run_results.json
    sla = PythonOperator(
        task_id="table_sla",
        python_callable=table_sla,
        op_kwargs={"target_dir": f"{DBT_DIR}/target/{target}", "target": target,
                   "interval_end": "{{ data_interval_end }}"},
        trigger_rule="all_done",
        retries=0,
    )
    upstream >> loads >> dbt_build >> freshness >> alert
    telemetry >> dbt_build
    dbt_build >> sla
    return dbt_build


with DAG(
    dag_id="logistics_medallion",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    schedule="0 6 * * *",
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": pendulum.duration(minutes=2)},
    tags=["portfolio", "medallion"],
) as dag:

    generate = PythonOperator(
        task_id="generate_landing",
        python_callable=generate_batch,
        op_kwargs={"batch_date": BATCH_DATE},
    )

    # Telemetri batch yang sama harus sudah di bronze sebelum dbt (fct_truck_utilization). Jadwal 05:00 vs 06:00
    # biasanya cukup, tapi 23 Des laptop mati pagi: dua DAG menyusul barengan jam 09:00 dan dbt selesai 3 menit
    # sebelum telemetri masuk, utilisasi 22 Des hilang tanpa alert. Logical date telemetry_daily 1 jam lebih awal.
    # soft_fail: kalau telemetri gagal / tidak datang dalam 2 jam, sensor di-skip dan build tetap jalan; test
    # assert_utilization_covers_latest_batch yang lalu membuat build merah dan table_sla mengirim alert.
    wait_telemetry = ExternalTaskSensor(
        task_id="wait_telemetry",
        external_dag_id="telemetry_daily",
        external_task_ids=[f"bronze_truck_daily_{t}" for t in TARGETS],
        execution_delta=pendulum.duration(hours=1),
        allowed_states=["success"],
        failed_states=["failed", "upstream_failed"],
        mode="reschedule",
        poke_interval=300,
        timeout=2 * 3600,
        soft_fail=True,
        retries=0,
    )

    builds = []
    for name in TARGETS:
        if name == "local":  # tanpa group, supaya task_id & riwayat run lama tetap nyambung
            builds.append(build_target(name, generate, wait_telemetry))
        else:
            with TaskGroup(name):
                builds.append(build_target(name, generate, wait_telemetry))

    if {"local", "bq"} <= set(TARGETS):
        builds >> PythonOperator(task_id="reconcile", python_callable=reconcile)
