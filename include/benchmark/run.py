"""Jalankan query benchmark telemetri di Postgres atau BigQuery, 3×, cetak waktu + hasil ringkas.

  python -m benchmark.run postgres
  python -m benchmark.run bigquery     # cache mati, dry-run + maximum_bytes_billed lewat finops.bq_guard
"""
from __future__ import annotations

import os
import statistics
import sys
import time

from benchmark.sql import render

RUNS = 3


def summary(rows) -> str:
    """Sidik jari hasil untuk dibandingkan antar engine: jumlah baris, total km, total jam jalan, total ping."""
    km = sum(float(r[2]) for r in rows)
    hours = sum(float(r[3]) for r in rows)
    pings = sum(int(r[5]) for r in rows)
    return f"{len(rows)} truk-hari, km {km:,.1f}, jam jalan {hours:,.2f}, ping {pings:,}"


def run_postgres():
    import psycopg2

    conn = psycopg2.connect(host=os.getenv("DWH_PG_HOST", "postgres"), port=int(os.getenv("DWH_PG_PORT", "5432")),
                            dbname=os.getenv("DWH_PG_DB", "dwh"), user=os.getenv("DWH_PG_USER", "dwh"),
                            password=os.getenv("DWH_PG_PASSWORD", "dwh"))
    sql = render("postgres", "bench.pings")
    times = []
    with conn.cursor() as cur:
        for i in range(RUNS):
            t = time.time()
            cur.execute(sql)
            rows = cur.fetchall()
            times.append(time.time() - t)
            print(f"  run {i + 1}: {times[-1]:.1f} dtk")
    conn.close()
    print(f"[postgres] median {statistics.median(times):.1f} dtk | {summary(rows)}")


def run_bigquery():
    from google.cloud import bigquery

    from finops import bq_guard

    client = bq_guard.get_client()
    sql = render("bigquery", f"`{client.project}.bench.pings`")
    est = bq_guard.check(client, sql)
    print(f"  dry-run: {est / 1024**2:.0f} MiB akan dibaca")
    cfg = bigquery.QueryJobConfig(use_query_cache=False, maximum_bytes_billed=bq_guard.DEFAULT_LIMIT)
    times = []
    for i in range(RUNS):
        t = time.time()
        job = client.query(sql, job_config=cfg)
        rows = list(job.result())
        times.append(time.time() - t)
        print(f"  run {i + 1}: {times[-1]:.1f} dtk (di server {(job.ended - job.started).total_seconds():.1f} dtk, "
              f"slot {job.slot_millis / 1000:.0f} dtk, dibaca {job.total_bytes_processed / 1024**2:.0f} MiB, "
              f"ditagih {job.total_bytes_billed / 1024**2:.0f} MiB)")
    print(f"[bigquery] median {statistics.median(times):.1f} dtk | {summary(rows)}")


if __name__ == "__main__":
    {"postgres": run_postgres, "bigquery": run_bigquery}[sys.argv[1]]()
