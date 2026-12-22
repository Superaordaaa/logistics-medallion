import json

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
