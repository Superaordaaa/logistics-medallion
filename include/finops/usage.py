"""Counter pemakaian BigQuery: INFORMATION_SCHEMA -> ops.bq_usage_daily -> laporan Discord.

Sandbox nggak mendukung DML, jadi tabel dibangun ulang dengan CREATE OR REPLACE TABLE.
Sumbernya menyimpan riwayat 180 hari, dan query counter ini sendiri ikut tercatat di run berikutnya.
"""
from __future__ import annotations

import datetime as dt
import os
from zoneinfo import ZoneInfo

from finops import bq_guard
from finops.cost import Report, project_month_end

# Asumsi: bulan tagihan Google Cloud mengikuti Pacific Time.
BILLING_TZ = "America/Los_Angeles"


def _region() -> str:
    return f"region-{os.getenv('BQ_LOCATION', 'US').lower()}"


def usage_sql(project: str) -> str:
    # SCRIPT dikecualikan karena nilainya sudah termasuk jumlah child job (kalau ikut, terhitung dua kali)
    return f"""
CREATE OR REPLACE TABLE `{project}.ops.bq_usage_daily` AS
SELECT
    DATE(creation_time, '{BILLING_TZ}') AS usage_date,
    COUNT(*) AS query_count,
    COUNTIF(cache_hit) AS cache_hit_count,
    SUM(COALESCE(total_bytes_processed, 0)) AS bytes_processed,
    SUM(COALESCE(total_bytes_billed, 0)) AS bytes_billed
FROM `{project}.{_region()}.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 180 DAY)
    AND job_type = 'QUERY'
    AND state = 'DONE'
    AND COALESCE(statement_type, '') != 'SCRIPT'
GROUP BY usage_date
"""


def month_sql(project: str, month_start: dt.date) -> str:
    return (
        f"SELECT COALESCE(SUM(bytes_billed), 0) AS n FROM `{project}.ops.bq_usage_daily` "
        f"WHERE usage_date >= DATE '{month_start:%Y-%m-%d}'"
    )


def storage_sql(project: str) -> str:
    return (
        "SELECT COALESCE(SUM(total_logical_bytes), 0) AS n "
        f"FROM `{project}.{_region()}.INFORMATION_SCHEMA.TABLE_STORAGE` WHERE NOT deleted"
    )


def refresh_usage() -> None:
    from google.cloud import bigquery

    client = bq_guard.get_client()
    ds = bigquery.Dataset(f"{client.project}.ops")
    ds.location = os.getenv("BQ_LOCATION", "US")
    client.create_dataset(ds, exists_ok=True)
    bq_guard.run(client, usage_sql(client.project))


def build_report(client, now: dt.datetime) -> Report:
    def scalar(sql: str) -> int:
        return int(next(iter(bq_guard.run(client, sql))).n)

    billed = scalar(month_sql(client.project, now.date().replace(day=1)))
    return Report(billed, project_month_end(billed, now), scalar(storage_sql(client.project)))


def send_discord(text: str) -> None:
    import requests

    r = requests.post(os.environ["DISCORD_WEBHOOK_URL"], json={"content": text}, timeout=30)
    if not r.ok:
        # Jangan pakai raise_for_status(): pesannya memuat URL webhook, dan itu secret
        raise RuntimeError(f"Discord menolak pesan: HTTP {r.status_code}")


def report_usage() -> None:
    now = dt.datetime.now(ZoneInfo(BILLING_TZ))
    text = build_report(bq_guard.get_client(), now).message(now)
    print(text)
    if os.getenv("DISCORD_WEBHOOK_URL"):
        send_discord(text)
    else:
        print("DISCORD_WEBHOOK_URL kosong, laporan cuma masuk log")
