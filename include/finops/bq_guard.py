"""Dry-run dulu, tolak query yang melewati batas.

  python -m finops.bq_guard query.sql            # cuma cek
  python -m finops.bq_guard query.sql --run      # cek, lalu jalankan dengan maximum_bytes_billed

Dry-run gratis. Batas default 1 GB, sama dengan maximum_bytes_billed di profiles.yml.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from finops.cost import billed_bytes, human

DEFAULT_LIMIT = 1_000_000_000


class QueryTooExpensive(RuntimeError):
    pass


def get_client():
    from google.cloud import bigquery

    return bigquery.Client(project=os.environ["GCP_PROJECT_ID"], location=os.getenv("BQ_LOCATION", "US"))


def check(client, sql: str, limit: int = DEFAULT_LIMIT) -> int:
    """Kembalikan perkiraan bytes yang ditagih, atau raise QueryTooExpensive."""
    from google.cloud import bigquery

    job = client.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    estimate = billed_bytes(job.total_bytes_processed or 0, len(job.referenced_tables or []))
    if estimate > limit:
        raise QueryTooExpensive(f"Query ditolak: perkiraan {human(estimate)}, batas {human(limit)}")
    return estimate


def run(client, sql: str, limit: int = DEFAULT_LIMIT):
    """Cek dulu, lalu jalankan. maximum_bytes_billed tetap dipasang sebagai rem di sisi server."""
    from google.cloud import bigquery

    check(client, sql, limit)
    return client.query(sql, job_config=bigquery.QueryJobConfig(maximum_bytes_billed=limit)).result()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Dry-run guard untuk query BigQuery")
    p.add_argument("file", help="file .sql, atau - untuk stdin")
    p.add_argument("--limit", type=int, default=DEFAULT_LIMIT, help="batas bytes (default 1 GB)")
    p.add_argument("--run", action="store_true", help="jalankan kalau lolos")
    a = p.parse_args(argv)
    sql = sys.stdin.read() if a.file == "-" else Path(a.file).read_text(encoding="utf-8")
    client = get_client()
    try:
        print(f"Lolos: perkiraan {human(check(client, sql, a.limit))}, batas {human(a.limit)}")
    except QueryTooExpensive as e:
        print(e, file=sys.stderr)
        return 1
    if a.run:
        for row in run(client, sql, a.limit):
            print(dict(row))
    return 0


if __name__ == "__main__":
    sys.exit(main())
