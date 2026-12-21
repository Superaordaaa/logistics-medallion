"""Muat ping telemetri mentah (30 hari) ke schema/dataset `bench`, khusus benchmark. BUKAN bronze.

  python -m benchmark.load_pings postgres
  python -m benchmark.load_pings bigquery      # ±7,8 juta baris; hapus lagi: python -m benchmark.load_pings drop-bq

Load job BigQuery gratis, tapi tabelnya makan jatah storage sandbox, jadi dihapus setelah benchmark.
"""
from __future__ import annotations

import datetime as dt
import io
import os
import sys
from pathlib import Path

from benchmark.sql import END, START

PINGS_DIR = Path("/opt/airflow/data/telemetry/pings")
COLS = ["truck_id", "event_ts", "lat", "lon", "speed_kmh", "odometer_km", "ignition_on", "dt"]


def _days():
    a, b = dt.date.fromisoformat(START), dt.date.fromisoformat(END)
    return [a + dt.timedelta(days=i) for i in range((b - a).days + 1)]


def _table(day):
    import pyarrow as pa
    import pyarrow.parquet as pq

    t = pq.read_table(PINGS_DIR / f"dt={day}" / "pings.parquet")
    return t.append_column("dt", pa.array([day] * t.num_rows, pa.date32())).select(COLS)


def load_postgres() -> int:
    import psycopg2
    import pyarrow.csv as pc

    conn = psycopg2.connect(host=os.getenv("DWH_PG_HOST", "postgres"), port=int(os.getenv("DWH_PG_PORT", "5432")),
                            dbname=os.getenv("DWH_PG_DB", "dwh"), user=os.getenv("DWH_PG_USER", "dwh"),
                            password=os.getenv("DWH_PG_PASSWORD", "dwh"))
    n = 0
    with conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS bench")
        cur.execute("DROP TABLE IF EXISTS bench.pings")
        cur.execute("CREATE TABLE bench.pings (truck_id text, event_ts timestamp, lat float8, lon float8, "
                    "speed_kmh float8, odometer_km float8, ignition_on boolean, dt date)")
        for day in _days():
            buf = io.BytesIO()
            pc.write_csv(_table(day), buf)
            buf.seek(0)
            cur.copy_expert(f"COPY bench.pings ({', '.join(COLS)}) FROM STDIN WITH CSV HEADER", buf)
            n += cur.rowcount
        cur.execute("ANALYZE bench.pings")
    conn.close()
    print(f"[postgres] bench.pings {n} baris")
    return n


def _bq():
    from google.cloud import bigquery

    project = os.environ["GCP_PROJECT_ID"]
    return bigquery, bigquery.Client(project=project, location=os.getenv("BQ_LOCATION", "US")), f"{project}.bench"


def load_bigquery() -> int:
    import pyarrow.parquet as pq

    bigquery, client, ds = _bq()
    client.create_dataset(ds, exists_ok=True)
    client.delete_table(f"{ds}.pings", not_found_ok=True)
    cfg = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.PARQUET,
                                 write_disposition=bigquery.WriteDisposition.WRITE_APPEND)
    for day in _days():
        buf = io.BytesIO()
        pq.write_table(_table(day), buf)
        buf.seek(0)
        client.load_table_from_file(buf, f"{ds}.pings", job_config=cfg).result()
    t = client.get_table(f"{ds}.pings")
    print(f"[bigquery] bench.pings {t.num_rows} baris, {t.num_bytes / 1024**2:.0f} MiB storage")
    return t.num_rows


def drop_bigquery() -> None:
    _, client, ds = _bq()
    client.delete_dataset(ds, delete_contents=True, not_found_ok=True)
    print(f"[bigquery] dataset {ds} dihapus")


if __name__ == "__main__":
    {"postgres": load_postgres, "bigquery": load_bigquery, "drop-bq": drop_bigquery}[sys.argv[1]]()
