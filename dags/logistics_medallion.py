"""Daily batch: generate -> bronze -> dbt build (silver + gold).

Target ditentukan env DWH_TARGET (local / bq) di .env, jadi DAG-nya sama persis
untuk Postgres lokal maupun BigQuery sandbox.
"""
from __future__ import annotations

import os

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from generator.generate_data import generate_batch
from loader.load_bronze import load_file

ENTITIES = ["customers", "trucks", "routes", "shipments"]
DBT_DIR = "/opt/airflow/dbt/logistics_dwh"
DBT_BIN = "/opt/dbt_venv/bin/dbt"
# ds = tanggal UTC; jadwal 06:00 WIB = 23:00 UTC hari sebelumnya, jadi pakai tanggal WIB awal interval
BATCH_DATE = "{{ data_interval_start.in_timezone('Asia/Jakarta').strftime('%Y-%m-%d') }}"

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

    loads = [
        PythonOperator(
            task_id=f"bronze_{e}",
            python_callable=load_file,
            op_kwargs={"entity": e, "batch_date": BATCH_DATE},
        )
        for e in ENTITIES
    ]

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} build "
            f"--profiles-dir {DBT_DIR} --target {os.getenv('DWH_TARGET', 'local')}"
        ),
        append_env=True,
    )

    generate >> loads >> dbt_build
