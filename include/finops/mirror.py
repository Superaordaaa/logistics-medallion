"""Salin ops.bq_usage_daily dari BigQuery ke Postgres lokal, untuk panel Superset.

Alasannya: membuka dashboard jadi nggak memakan kuota BigQuery, Superset nggak perlu key GCP,
dan riwayatnya tetap ada walau tabel sandbox expire setelah 60 hari.
"""
from __future__ import annotations

import os

from finops import bq_guard
from finops.cost import FREE_QUERY_BYTES

COLUMNS = ["usage_date", "query_count", "cache_hit_count", "bytes_processed", "bytes_billed",
           "load_job_count", "small_query_count"]

DDL = f"""
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.bq_usage_daily (
    usage_date date PRIMARY KEY,
    query_count bigint NOT NULL,
    cache_hit_count bigint NOT NULL,
    bytes_processed bigint NOT NULL,
    bytes_billed bigint NOT NULL
);
-- Kolom Fase 5. ADD COLUMN IF NOT EXISTS supaya tabel yang sudah ada di laptop tidak perlu dihapus.
ALTER TABLE ops.bq_usage_daily ADD COLUMN IF NOT EXISTS load_job_count bigint NOT NULL DEFAULT 0;
ALTER TABLE ops.bq_usage_daily ADD COLUMN IF NOT EXISTS small_query_count bigint NOT NULL DEFAULT 0;
CREATE OR REPLACE VIEW ops.bq_usage_monthly AS
SELECT
    usage_date,
    query_count,
    cache_hit_count,
    bytes_billed,
    SUM(bytes_billed) OVER (
        PARTITION BY date_trunc('month', usage_date) ORDER BY usage_date
    ) AS bytes_billed_mtd,
    CAST({FREE_QUERY_BYTES} AS bigint) AS free_query_bytes,
    date_trunc('month', usage_date)
        = date_trunc('month', now() AT TIME ZONE 'America/Los_Angeles') AS is_current_month
FROM ops.bq_usage_daily;
"""

# GREATEST: hari di ujung jendela 180 hari cuma terbaca sebagian, jangan sampai menimpa angka yang sudah lengkap
UPSERT = f"""
INSERT INTO ops.bq_usage_daily ({", ".join(COLUMNS)}) VALUES ({", ".join(["%s"] * len(COLUMNS))})
ON CONFLICT (usage_date) DO UPDATE SET
    {", ".join(f"{c} = GREATEST(ops.bq_usage_daily.{c}, EXCLUDED.{c})" for c in COLUMNS[1:])}
"""


def mirror_usage() -> int:
    import psycopg2

    client = bq_guard.get_client()
    sql = f"SELECT {', '.join(COLUMNS)} FROM `{client.project}.ops.bq_usage_daily`"
    rows = [tuple(r[c] for c in COLUMNS) for r in bq_guard.run(client, sql)]
    conn = psycopg2.connect(
        host=os.getenv("DWH_PG_HOST", "postgres"),
        port=int(os.getenv("DWH_PG_PORT", "5432")),
        dbname=os.getenv("DWH_PG_DB", "dwh"),
        user=os.getenv("DWH_PG_USER", "dwh"),
        password=os.getenv("DWH_PG_PASSWORD", "dwh"),
    )
    try:
        with conn, conn.cursor() as cur:
            cur.execute(DDL)
            cur.executemany(UPSERT, rows)
    finally:
        conn.close()
    print(f"ops.bq_usage_daily: {len(rows)} hari disalin ke Postgres")
    return len(rows)
