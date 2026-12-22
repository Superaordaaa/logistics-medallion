"""Counter pemakaian BigQuery: INFORMATION_SCHEMA -> ops.bq_usage_daily -> laporan Telegram.

Sandbox nggak mendukung DML, jadi tabel dibangun ulang dengan CREATE OR REPLACE TABLE.
Sumbernya menyimpan riwayat 180 hari, dan query counter ini sendiri ikut tercatat di run berikutnya.
"""
from __future__ import annotations

import datetime as dt
import os
from zoneinfo import ZoneInfo

from finops import bq_guard, telegram
from finops.cost import Report, project_month_end

# Asumsi: bulan tagihan Google Cloud mengikuti Pacific Time.
BILLING_TZ = "America/Los_Angeles"


def _region() -> str:
    return f"region-{os.getenv('BQ_LOCATION', 'US').lower()}"


def usage_sql(project: str) -> str:
    # SCRIPT dikecualikan karena nilainya sudah termasuk jumlah child job (kalau ikut, terhitung dua kali).
    # load_job_count (Fase 5): load job gratis, tapi ada kuota harian per tabel, jadi tetap dihitung.
    # small_query_count: query yang ditagih lebih dari yang dibaca, yaitu kena minimum 10 MB per tabel.
    #   Di Fase 5 satu siklus stream (cek file loader + dbt model stream) membaca 0,36 MiB tapi ditagih 110 MiB.
    return f"""
CREATE OR REPLACE TABLE `{project}.ops.bq_usage_daily` AS
SELECT
    DATE(creation_time, '{BILLING_TZ}') AS usage_date,
    COUNTIF(job_type = 'QUERY') AS query_count,
    COUNTIF(job_type = 'QUERY' AND cache_hit) AS cache_hit_count,
    COUNTIF(job_type = 'LOAD') AS load_job_count,
    COUNTIF(job_type = 'QUERY' AND COALESCE(total_bytes_billed, 0) > COALESCE(total_bytes_processed, 0))
        AS small_query_count,
    SUM(COALESCE(total_bytes_processed, 0)) AS bytes_processed,
    SUM(COALESCE(total_bytes_billed, 0)) AS bytes_billed
FROM `{project}.{_region()}.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 180 DAY)
    AND job_type IN ('QUERY', 'LOAD')
    AND state = 'DONE'
    AND COALESCE(statement_type, '') != 'SCRIPT'
GROUP BY usage_date
"""


def month_sql(project: str, month_start: dt.date) -> str:
    return (
        "SELECT COALESCE(SUM(bytes_billed), 0) AS n, COALESCE(SUM(query_count), 0) AS queries, "
        "COALESCE(SUM(small_query_count), 0) AS small_queries, COALESCE(SUM(load_job_count), 0) AS load_jobs "
        f"FROM `{project}.ops.bq_usage_daily` WHERE usage_date >= DATE '{month_start:%Y-%m-%d}'"
    )


def storage_bytes(client) -> int:
    """Ukuran semua tabel lewat metadata API (gratis). TABLE_STORAGE butuh diaktifkan admin project dulu."""
    return sum(
        client.get_table(t.reference).num_bytes or 0
        for d in client.list_datasets()
        for t in client.list_tables(d.reference)
    )


def refresh_usage() -> None:
    from google.cloud import bigquery

    client = bq_guard.get_client()
    ds = bigquery.Dataset(f"{client.project}.ops")
    ds.location = os.getenv("BQ_LOCATION", "US")
    client.create_dataset(ds, exists_ok=True)
    bq_guard.run(client, usage_sql(client.project))


def build_report(client, now: dt.datetime) -> Report:
    rows = bq_guard.run(client, month_sql(client.project, now.date().replace(day=1)))
    r = next(iter(rows))
    billed = int(r.n)
    return Report(billed, project_month_end(billed, now), storage_bytes(client),
                  queries=int(r.queries), small_queries=int(r.small_queries), load_jobs=int(r.load_jobs))


def current_report() -> str:
    now = dt.datetime.now(ZoneInfo(BILLING_TZ))
    return build_report(bq_guard.get_client(), now).message(now)


def report_usage() -> None:
    text = current_report()
    print(text)
    if os.getenv("TELEGRAM_BOT_TOKEN") and os.getenv("TELEGRAM_USER_ID"):
        telegram.send(text)
    else:
        print("TELEGRAM_BOT_TOKEN / TELEGRAM_USER_ID kosong, laporan cuma masuk log")
