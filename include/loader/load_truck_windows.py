"""Load output stream_truck_events (window 5 menit per truk, Parquet) ke bronze.raw_truck_window_5m. Incremental.

1. Daftar file SAH dibaca dari log `_spark_metadata/` milik file sink Spark, bukan dari isi folder.
   File dari micro-batch yang gagal bisa tertinggal di folder tapi tidak tercatat di log. spark.read otomatis
   mengabaikannya; loader ini (pyarrow) harus melakukannya sendiri, kalau tidak data setengah jadi masuk bronze.
   Log: satu file per batch (baris JSON {"path", "action"}), tiap 10 batch dirangkum ke <n>.compact.
2. File yang sudah ada di kolom `_source_file` bronze target itu dilewati, jadi aman dijalankan berulang.
3. Semua file baru = satu CSV = satu load job (stream menulis puluhan file kecil per jam).
4. Opsional `state_dir` (dipakai DAG per jam): daftar file yang sudah dimuat disimpan lokal per target. Kalau log
   sink tidak punya file baru dibanding state, bronze tidak ditanya sama sekali, jadi jam-jam tanpa stream tidak
   memakan query BigQuery (minimum 10 MB per query). State cuma jalan pintas: kalau ada file baru, bronze tetap
   jadi sumber kebenaran.

Aturan bronze sama dengan load_bronze (ADR-0001): teks + _batch_date (= dt), _loaded_at, _source_file.

  python -m loader.load_truck_windows --target local
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import tempfile
from pathlib import Path

from loader.load_bronze import META_COLS, _load_bigquery, _load_postgres

TABLE = "raw_truck_window_5m"
SINK_DIR = "/opt/airflow/data/streaming/truck_window_5m"


def committed_files(sink_dir: str = SINK_DIR) -> list[str]:
    """Path relatif (mis. dt=2026-12-21/part-...parquet) dari semua file yang tercatat di _spark_metadata."""
    log = Path(sink_dir, "_spark_metadata")
    if not log.exists():
        return []
    files: dict[str, str] = {}
    # cuma "<n>" dan "<n>.compact"; Hadoop juga menaruh checksum tersembunyi (".5.crc") di folder ini
    entries = [p for p in log.iterdir() if p.name.split(".")[0].isdigit() and p.suffix in ("", ".compact")]
    for entry in sorted(entries, key=lambda p: int(p.name.split(".")[0])):
        for line in entry.read_text(encoding="utf-8").splitlines()[1:]:   # baris 1 = versi ("v1")
            if not line.strip():
                continue
            rec = json.loads(line)
            rel = rec["path"].split("truck_window_5m/", 1)[1]
            files[rel] = rec.get("action", "add")
    return sorted(p for p, action in files.items() if action == "add")


def _loaded_postgres() -> set[str]:
    import psycopg2

    conn = psycopg2.connect(host=os.getenv("DWH_PG_HOST", "postgres"), port=int(os.getenv("DWH_PG_PORT", "5432")),
                            dbname=os.getenv("DWH_PG_DB", "dwh"), user=os.getenv("DWH_PG_USER", "dwh"),
                            password=os.getenv("DWH_PG_PASSWORD", "dwh"))
    with conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s)", (f"bronze.{TABLE}",))
        if cur.fetchone()[0] is None:
            return set()
        cur.execute(f"SELECT DISTINCT _source_file FROM bronze.{TABLE}")
        out = {r[0] for r in cur.fetchall()}
    conn.close()
    return out


def _loaded_bigquery() -> set[str]:
    from google.api_core.exceptions import NotFound

    from finops import bq_guard

    client = bq_guard.get_client()
    try:
        client.get_table(f"{client.project}.bronze.{TABLE}")
    except NotFound:
        return set()
    return {r[0] for r in bq_guard.run(client, f"SELECT DISTINCT _source_file FROM `{client.project}.bronze.{TABLE}`")}


def to_csv(files: list[str], sink_dir: str) -> tuple[str, list[str], int]:
    import pyarrow.parquet as pq

    loaded_at = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    tmp = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, newline="", encoding="utf-8")
    cols, n = None, 0
    with tmp:
        w = csv.writer(tmp)
        for rel in files:
            day = rel.split("/", 1)[0].removeprefix("dt=")
            table = pq.read_table(Path(sink_dir, rel))
            if cols is None:
                cols = ["dt"] + table.column_names + META_COLS
                w.writerow(cols)
            for row in table.to_pylist():
                w.writerow([day] + ["" if v is None else str(v) for v in row.values()] + [day, loaded_at, rel])
                n += 1
    return tmp.name, cols, n


def _read_state(path: Path | None) -> set[str]:
    return set(json.loads(path.read_text(encoding="utf-8"))) if path and path.exists() else set()


def _write_state(path: Path | None, files: list[str]) -> None:
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(sorted(files)), encoding="utf-8")


def load_truck_windows(target: str | None = None, sink_dir: str = SINK_DIR, state_dir: str | None = None) -> int:
    target = target or os.getenv("DWH_TARGET", "local")
    committed = committed_files(sink_dir)
    state = Path(state_dir, f"{target}.json") if state_dir else None
    if state and set(committed) <= _read_state(state):
        print(f"[{target}] bronze.{TABLE}: tidak ada file baru di log sink (bronze tidak dicek)")
        return 0
    loaded = {"local": _loaded_postgres, "bq": _loaded_bigquery}[target]()
    new = [f for f in committed if f not in loaded]
    if not new:
        print(f"[{target}] bronze.{TABLE}: tidak ada file baru")
        _write_state(state, committed)
        return 0
    path, cols, n = to_csv(new, sink_dir)
    try:
        got = (_load_postgres if target == "local" else _load_bigquery)(path, TABLE, cols)
    finally:
        os.unlink(path)
    if got != n:
        raise RuntimeError(f"[{target}] bronze.{TABLE}: {n} baris dibaca, {got} termuat")
    _write_state(state, committed)   # baru ditulis setelah load sukses
    print(f"[{target}] bronze.{TABLE} +{got} rows dari {len(new)} file")
    return got


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", choices=["local", "bq"])
    ap.add_argument("--sink-dir", default=SINK_DIR)
    a = ap.parse_args()
    load_truck_windows(a.target, a.sink_dir)
