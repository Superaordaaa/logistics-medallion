import csv
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from loader import load_telemetry as lt
from loader.load_bronze import META_COLS


def _write_day(root, day, rows):
    d = root / f"dt={day}"
    d.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(rows), d / "part-00000.parquet")


ROW = {"truck_id": "T001", "km": 780.0, "avg_speed_kmh": None, "stops_over_30m": 1}


def test_to_csv_combines_days_as_text_with_metadata(tmp_path):
    _write_day(tmp_path, "2026-12-01", [ROW, {**ROW, "truck_id": "T002"}])
    _write_day(tmp_path, "2026-12-02", [ROW])
    path, cols, n = lt.to_csv("2026-12-01", "2026-12-02", str(tmp_path))
    try:
        assert n == 3
        assert cols == ["dt", "truck_id", "km", "avg_speed_kmh", "stops_over_30m"] + META_COLS
        with open(path, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        assert [r["dt"] for r in rows] == ["2026-12-01", "2026-12-01", "2026-12-02"]
        assert rows[0]["km"] == "780.0" and rows[0]["avg_speed_kmh"] == ""   # None → string kosong
        assert rows[2]["_batch_date"] == "2026-12-02"
        assert rows[2]["_source_file"] == "telemetry_daily/dt=2026-12-02/part-00000.parquet"
    finally:
        os.unlink(path)


def test_to_csv_fails_on_missing_day(tmp_path):
    _write_day(tmp_path, "2026-12-01", [ROW])
    with pytest.raises(FileNotFoundError, match="2026-12-02"):
        lt.to_csv("2026-12-01", "2026-12-02", str(tmp_path))
