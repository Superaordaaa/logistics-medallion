import csv
import os

import pytest

from loader import load_bronze as lb


def test_with_metadata_appends_columns(tmp_path):
    src = tmp_path / "x.csv"
    src.write_text("a,b\n1,2\n3,4\n", encoding="utf-8")
    out, cols = lb._with_metadata(str(src), "2026-12-10")
    try:
        assert cols == ["a", "b"] + lb.META_COLS
        with open(out, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        assert len(rows) == 2
        assert all(r["_batch_date"] == "2026-12-10" for r in rows)
        assert all(r["_source_file"] == "x.csv" for r in rows)
        assert len({r["_loaded_at"] for r in rows}) == 1   # satu batch, satu timestamp
    finally:
        os.unlink(out)


def test_unknown_target_rejected(tmp_path, monkeypatch):
    (tmp_path / "2026-12-10").mkdir()
    (tmp_path / "2026-12-10" / "routes.csv").write_text("a\n1\n", encoding="utf-8")
    monkeypatch.setenv("DWH_TARGET", "snowflake")
    with pytest.raises(ValueError):
        lb.load_file("routes", "2026-12-10", landing_dir=str(tmp_path))
