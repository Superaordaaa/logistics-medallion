from datetime import datetime, timezone

from monitoring.table_sla import check, deadline, evaluate

END = datetime(2026, 12, 21, 23, 0, tzinfo=timezone.utc)  # jalan 22 Des 06:00 WIB


def manifest(*names, ready="06:30"):
    nodes = {f"model.p.{n}": {"resource_type": "model", "config": {"meta": {"data_sla": {"ready_by_wib": ready}}}}
             for n in names}
    nodes["model.p.stg_x"] = {"resource_type": "model", "config": {"meta": {}}}
    return {"nodes": nodes}


def result(name, done="2026-12-21T23:03:00Z", status="success"):
    return {"unique_id": f"model.p.{name}", "status": status,
            "timing": [{"name": "execute", "completed_at": done}]}


def run_results(*results, which="build", generated="2026-12-21T23:04:00Z"):
    return {"args": {"which": which}, "metadata": {"generated_at": generated}, "results": list(results)}


def test_deadline_uses_wib_day_of_run():
    assert deadline(END, "06:30") == datetime(2026, 12, 21, 23, 30, tzinfo=timezone.utc)


def test_on_time_failed_late_and_missing():
    m = manifest("fct_a", "fct_b", "fct_c", "fct_d")
    rr = run_results(result("fct_a"), result("fct_b", status="error"), result("fct_c", done="2026-12-21T23:41:00Z"))
    got = {x.model: x.status for x in evaluate(rr, m, END)}
    assert got == {"fct_b": "GAGAL", "fct_c": "TELAT", "fct_d": "TIDAK_DIBANGUN"}


def test_run_results_from_older_build_count_as_not_built():
    m = manifest("fct_a")
    rr = run_results(result("fct_a", done="2026-12-20T23:03:00Z"), generated="2026-12-20T23:04:00Z")
    assert [x.status for x in evaluate(rr, m, END)] == ["TIDAK_DIBANGUN"]


def test_run_results_from_other_command_count_as_not_built():
    rr = run_results(result("fct_a"), which="generate")
    assert [x.status for x in evaluate(rr, manifest("fct_a"), END)] == ["TIDAK_DIBANGUN"]


def test_check_sends_only_on_miss_and_skips_backfill(tmp_path):
    (tmp_path / "manifest.json").write_text(__import__("json").dumps(manifest("fct_a")))
    (tmp_path / "run_results.json").write_text(__import__("json").dumps(
        run_results(result("fct_a", done="2026-12-21T23:50:00Z"))))
    sent = []
    on_day = datetime(2026, 12, 21, 23, 55, tzinfo=timezone.utc)
    assert len(check(str(tmp_path), "local", END.isoformat(), now=on_day, send=sent.append)) == 1
    assert "fct_a: TELAT" in sent[0] and "telat 20 menit" in sent[0]
    weeks_later = datetime(2027, 1, 5, tzinfo=timezone.utc)
    assert check(str(tmp_path), "local", END.isoformat(), now=weeks_later, send=sent.append) == []
    assert len(sent) == 1
