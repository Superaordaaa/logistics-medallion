import json

from monitoring.freshness import Stale, check, message, stale_sources

MANIFEST = {"sources": {
    "source.logistics_dwh.bronze.raw_shipments": {"meta": {}},
    "source.logistics_dwh.bronze.raw_trucks": {"meta": {}},
    "source.logistics_dwh.bronze.raw_truck_window_5m": {"meta": {"alert": False}},
}}


def result(name, status, ago=3600.0):
    return {"unique_id": f"source.logistics_dwh.bronze.{name}", "status": status,
            "max_loaded_at_time_ago_in_s": ago}


def test_only_stale_and_alertable_sources_are_reported():
    sources = {"results": [result("raw_shipments", "warn", 27 * 3600), result("raw_trucks", "pass"),
                           result("raw_truck_window_5m", "warn", 40 * 3600)]}
    assert stale_sources(sources, MANIFEST) == [Stale("bronze.raw_shipments", "warn", 27.0)]


def test_errors_come_first_and_runtime_errors_have_no_age():
    sources = {"results": [result("raw_shipments", "warn"), result("raw_trucks", "runtime error", None)]}
    rows = stale_sources(sources, MANIFEST)
    assert [r.status for r in rows] == ["runtime error", "warn"]
    text = message(rows, "local")
    assert "gagal dicek" in text and "2 source" in text


def test_check_sends_only_when_something_is_stale(tmp_path):
    sent = []
    (tmp_path / "manifest.json").write_text(json.dumps(MANIFEST))
    (tmp_path / "sources.json").write_text(json.dumps({"results": [result("raw_shipments", "pass")]}))
    assert check(str(tmp_path), "local", send=sent.append) == [] and sent == []

    (tmp_path / "sources.json").write_text(json.dumps({"results": [result("raw_shipments", "error", 51 * 3600)]}))
    check(str(tmp_path), "bq", send=sent.append)
    assert len(sent) == 1 and "ERROR" in sent[0] and "(bq)" in sent[0]
