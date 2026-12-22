import json

from loader import load_truck_windows as ltw
from loader.load_truck_windows import committed_files


def _log(dirpath, name, paths):
    lines = ["v1"] + [json.dumps({"path": f"file:///opt/data/streaming/truck_window_5m/{p}", "action": "add"})
                      for p in paths]
    (dirpath / name).write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_committed_files_reads_log_not_folder(tmp_path):
    log = tmp_path / "_spark_metadata"
    log.mkdir()
    _log(log, "9.compact", ["dt=2026-12-21/a.parquet", "dt=2026-12-21/b.parquet"])
    _log(log, "10", ["dt=2026-12-21/c.parquet"])
    _log(log, "11", ["dt=2026-12-22/d.parquet"])
    (log / ".10.crc").write_bytes(b"\x00crc")   # checksum Hadoop, bukan log
    # file sisa batch gagal: ada di folder, tidak tercatat di log
    (tmp_path / "dt=2026-12-21").mkdir()
    (tmp_path / "dt=2026-12-21" / "orphan.parquet").write_bytes(b"")
    assert committed_files(str(tmp_path)) == [
        "dt=2026-12-21/a.parquet", "dt=2026-12-21/b.parquet", "dt=2026-12-21/c.parquet", "dt=2026-12-22/d.parquet"]


def test_committed_files_without_log(tmp_path):
    assert committed_files(str(tmp_path)) == []

def setup(monkeypatch, committed, loaded):
    calls = {"bronze_checked": 0, "loaded_files": []}

    def fake_loaded():
        calls["bronze_checked"] += 1
        return set(loaded)

    monkeypatch.setattr(ltw, "committed_files", lambda sink_dir: list(committed))
    monkeypatch.setattr(ltw, "_loaded_postgres", fake_loaded)
    monkeypatch.setattr(ltw, "to_csv", lambda files, sink_dir: (calls["loaded_files"].extend(files) or "x.csv", ["c"], len(files)))
    monkeypatch.setattr(ltw, "_load_postgres", lambda path, table, cols: len(calls["loaded_files"]))
    monkeypatch.setattr(ltw.os, "unlink", lambda p: None)
    return calls


def test_without_state_bronze_is_always_checked(monkeypatch):
    calls = setup(monkeypatch, ["a", "b"], ["a", "b"])
    assert ltw.load_truck_windows("local") == 0
    assert calls["bronze_checked"] == 1


def test_state_skips_bronze_query_when_sink_has_nothing_new(monkeypatch, tmp_path):
    calls = setup(monkeypatch, ["a", "b"], ["a"])
    assert ltw.load_truck_windows("local", state_dir=str(tmp_path)) == 1      # b dimuat, state ditulis
    assert calls["loaded_files"] == ["b"] and calls["bronze_checked"] == 1
    assert ltw.load_truck_windows("local", state_dir=str(tmp_path)) == 0      # jam berikutnya: tanpa query
    assert calls["bronze_checked"] == 1


def test_bronze_stays_the_source_of_truth_when_state_is_behind(monkeypatch, tmp_path):
    (tmp_path / "local.json").write_text('["a"]')
    calls = setup(monkeypatch, ["a", "b"], ["a", "b"])    # b sudah ada di bronze, state belum tahu
    assert ltw.load_truck_windows("local", state_dir=str(tmp_path)) == 0
    assert calls["loaded_files"] == [] and calls["bronze_checked"] == 1
    assert (tmp_path / "local.json").read_text() == '["a", "b"]'
