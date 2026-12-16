import csv

import pytest

from migration import backfill as bf


@pytest.fixture
def loads(tmp_path, monkeypatch):
    """Landing 3 batch + BigQuery palsu yang mencatat isi tiap load job."""
    for batch in ("2026-12-01", "2026-12-02", "2026-12-03"):
        (tmp_path / batch).mkdir()
        for entity in bf.ENTITIES:
            (tmp_path / batch / f"{entity}.csv").write_text(f"id,name\n1,{entity}\n", encoding="utf-8")
    calls = {}

    def fake_load(path, table, cols):
        with open(path, newline="", encoding="utf-8") as f:
            calls[table] = list(csv.DictReader(f))
        return len(calls[table])

    monkeypatch.setattr(bf.bq_guard, "get_client", lambda: None)
    monkeypatch.setattr(bf, "_load_bigquery", fake_load)
    return tmp_path, calls


def test_only_missing_batches_up_to_end_are_loaded(loads, monkeypatch):
    landing, calls = loads
    monkeypatch.setattr(bf, "loaded_batches", lambda client, table: {"2026-12-01"})
    bf.backfill(str(landing), end="2026-12-02")
    assert set(calls) == {f"raw_{e}" for e in bf.ENTITIES}
    assert all([r["_batch_date"] for r in rows] == ["2026-12-02"] for rows in calls.values())


def test_batches_are_merged_with_a_single_header(loads, monkeypatch):
    landing, calls = loads
    monkeypatch.setattr(bf, "loaded_batches", lambda client, table: set())
    bf.backfill(str(landing), end="2026-12-03")
    rows = calls["raw_trucks"]
    assert [r["_batch_date"] for r in rows] == ["2026-12-01", "2026-12-02", "2026-12-03"]
    assert {r["id"] for r in rows} == {"1"}


def test_nothing_is_loaded_when_complete(loads, monkeypatch):
    landing, calls = loads
    monkeypatch.setattr(bf, "loaded_batches", lambda client, table: {"2026-12-01", "2026-12-02", "2026-12-03"})
    bf.backfill(str(landing), end="2026-12-03")
    assert calls == {}
