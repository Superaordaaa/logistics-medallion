"""Counter biaya BigQuery harian. Butuh GCP_PROJECT_ID + key di .env; biarkan paused sampai sandbox siap."""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from finops.mirror import mirror_usage
from finops.usage import refresh_usage, report_usage

with DAG(
    dag_id="bq_cost_monitor",
    start_date=pendulum.datetime(2026, 12, 15, tz="Asia/Jakarta"),
    schedule="0 7 * * *",          # sejam setelah logistics_medallion
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": pendulum.duration(minutes=2)},
    tags=["portfolio", "finops"],
) as dag:
    refresh = PythonOperator(task_id="refresh_usage", python_callable=refresh_usage)
    # retries=0: kalau gagal setelah terkirim, jangan kirim pesan Telegram dobel
    report = PythonOperator(task_id="report_usage", python_callable=report_usage, retries=0)
    mirror = PythonOperator(task_id="mirror_usage", python_callable=mirror_usage)
    refresh >> [report, mirror]
