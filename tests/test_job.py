import datetime as dt
from zoneinfo import ZoneInfo

from job import run


def test_default_batch_date_is_yesterday_in_jakarta():
    # 23 Des 01:00 WIB = 22 Des 18:00 UTC → batch 22 Des
    now = dt.datetime(2026, 12, 22, 18, 0, tzinfo=ZoneInfo("UTC"))
    assert run.default_batch_date(now) == "2026-12-22"


def test_steps_call_generator_and_loader(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr("loader.load_bronze.load_file", lambda e, d, landing_dir, target: calls.append((e, d, target)))
    assert run.main(["generate", "--date", "2026-12-10", "--landing", str(tmp_path)]) == 0
    assert (tmp_path / "2026-12-10" / "shipments.csv").exists()
    assert run.main(["load", "--date", "2026-12-10", "--landing", str(tmp_path), "--target", "local"]) == 0
    assert [c[0] for c in calls] == run.ENTITIES and {c[2] for c in calls} == {"local"}


def test_dbt_step_passes_extra_args(monkeypatch):
    seen = []
    monkeypatch.setattr(run.subprocess, "call", lambda cmd: seen.append(cmd) or 0)
    assert run.main(["dbt", "--target", "bq", "--select", "stg_shipments+"]) == 0
    assert seen[0][:2] == ["dbt", "build"] and seen[0][-2:] == ["--select", "stg_shipments+"]
    assert "--target" in seen[0] and "bq" in seen[0]
