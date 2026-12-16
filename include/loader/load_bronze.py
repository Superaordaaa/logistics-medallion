"""Load one landing CSV into the bronze layer, backend dipilih lewat DWH_TARGET.

  local -> Postgres  bronze.raw_<entity>  (COPY)
  bq    -> BigQuery  <project>.bronze.raw_<entity>  (load job, gratis, tanpa GCS)

Bronze = append-only, semua kolom TEXT/STRING + metadata:
  _batch_date, _loaded_at, _source_file
Nggak pakai DELETE/MERGE di bronze -> aman buat batasan DML di sandbox.
Re-run batch yang sama cuma nambah baris; silver yang dedupe.
"""
from __future__ import annotations

import csv
import datetime as dt
import os
import tempfile
from pathlib import Path

META_COLS = ["_batch_date", "_loaded_at", "_source_file"]


def _with_metadata(src: str, batch_date: str) -> tuple[str, list[str]]:
    loaded_at = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    tmp = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, newline="", encoding="utf-8")
    with open(src, newline="", encoding="utf-8") as f, tmp:
        reader = csv.reader(f)
        header = next(reader)
        cols = header + META_COLS
        w = csv.writer(tmp)
        w.writerow(cols)
        for row in reader:
            w.writerow(row + [batch_date, loaded_at, Path(src).name])
    return tmp.name, cols


def _load_postgres(path: str, table: str, cols: list[str]) -> int:
    import psycopg2

    conn = psycopg2.connect(
        host=os.getenv("DWH_PG_HOST", "postgres"),
        port=int(os.getenv("DWH_PG_PORT", "5432")),
        dbname=os.getenv("DWH_PG_DB", "dwh"),
        user=os.getenv("DWH_PG_USER", "dwh"),
        password=os.getenv("DWH_PG_PASSWORD", "dwh"),
    )
    col_ddl = ", ".join(f'"{c}" text' for c in cols)
    col_list = ", ".join(f'"{c}"' for c in cols)
    with conn, conn.cursor() as cur:
        cur.execute(f"CREATE TABLE IF NOT EXISTS bronze.{table} ({col_ddl})")
        with open(path, encoding="utf-8") as f:
            cur.copy_expert(f"COPY bronze.{table} ({col_list}) FROM STDIN WITH CSV HEADER", f)
        n = cur.rowcount
    conn.close()
    return n


def _load_bigquery(path: str, table: str, cols: list[str]) -> int:
    from google.cloud import bigquery

    project = os.environ["GCP_PROJECT_ID"]
    location = os.getenv("BQ_LOCATION", "US")
    client = bigquery.Client(project=project, location=location)

    ds = bigquery.Dataset(f"{project}.bronze")
    ds.location = location
    client.create_dataset(ds, exists_ok=True)

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=[bigquery.SchemaField(c, "STRING") for c in cols],
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        allow_quoted_newlines=True,
    )
    with open(path, "rb") as f:
        job = client.load_table_from_file(f, f"{project}.bronze.{table}", job_config=job_config)
    job.result()
    return job.output_rows or 0


def load_file(entity: str, batch_date: str, landing_dir: str = "/opt/airflow/data/landing",
              target: str | None = None) -> int:
    src = str(Path(landing_dir) / batch_date / f"{entity}.csv")
    target = target or os.getenv("DWH_TARGET", "local")
    table = f"raw_{entity}"
    tmp, cols = _with_metadata(src, batch_date)
    try:
        if target == "local":
            n = _load_postgres(tmp, table, cols)
        elif target == "bq":
            n = _load_bigquery(tmp, table, cols)
        else:
            raise ValueError(f"DWH_TARGET tidak dikenal: {target}")
    finally:
        os.unlink(tmp)
    print(f"[{target}] bronze.{table} +{n} rows ({batch_date})")
    return n
