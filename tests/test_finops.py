import datetime as dt
import sys
import types

import pytest

from finops import bq_guard, usage
from finops.cost import GIB, MIB, TIB, Report, billed_bytes, project_month_end, simulated_usd


class FakeJob:
    def __init__(self, processed=0, tables=1, rows=()):
        self.total_bytes_processed = processed
        self.referenced_tables = ["t"] * tables
        self._rows = rows

    def result(self):
        return iter(self._rows)


class FakeClient:
    project = "demo"

    def __init__(self, processed=0, values=()):
        self.processed, self.values, self.executed = processed, list(values), []

    def query(self, sql, job_config):
        if getattr(job_config, "dry_run", False):
            return FakeJob(self.processed)
        self.executed.append((sql, job_config.maximum_bytes_billed))
        return FakeJob(rows=[types.SimpleNamespace(n=self.values.pop(0))] if self.values else [])


@pytest.fixture(autouse=True)
def fake_bigquery(monkeypatch):
    """CI nggak punya google-cloud-bigquery, jadi modulnya dipalsukan."""
    bq = types.ModuleType("google.cloud.bigquery")
    bq.QueryJobConfig = lambda **kw: types.SimpleNamespace(**kw)
    cloud = types.ModuleType("google.cloud")
    cloud.bigquery = bq
    google = types.ModuleType("google")
    google.cloud = cloud
    for name, mod in {"google": google, "google.cloud": cloud, "google.cloud.bigquery": bq}.items():
        monkeypatch.setitem(sys.modules, name, mod)


@pytest.mark.parametrize("processed,tables,expected", [
    (0, 0, 10 * MIB),
    (1, 1, 10 * MIB),
    (1, 3, 30 * MIB),
    (10 * MIB + 1, 1, 11 * MIB),
])
def test_billed_bytes(processed, tables, expected):
    assert billed_bytes(processed, tables) == expected


def test_projection_is_linear():
    # 10 hari penuh dari 30 hari
    assert project_month_end(100, dt.datetime(2026, 11, 11)) == 300


def test_projection_first_hour_does_not_explode():
    assert project_month_end(100, dt.datetime(2026, 12, 1, 1)) == 3100


def test_usd_only_above_free_tier():
    assert simulated_usd(TIB) == 0
    assert simulated_usd(3 * TIB) == 12.5


def test_warns_on_projection_or_storage():
    assert not Report(0, int(0.7 * TIB), 0).warn
    assert Report(0, int(0.71 * TIB), 0).warn
    assert Report(0, 0, 8 * GIB).warn


def test_guard_rejects_without_executing():
    client = FakeClient(processed=2 * GIB)
    with pytest.raises(bq_guard.QueryTooExpensive):
        bq_guard.run(client, "select 1")
    assert client.executed == []


def test_guard_passes_server_side_limit():
    client = FakeClient(processed=5)
    bq_guard.run(client, "select 1", limit=50 * MIB)
    assert client.executed == [("select 1", 50 * MIB)]


def test_build_report(monkeypatch):
    monkeypatch.setenv("BQ_LOCATION", "US")
    client = FakeClient(values=[10 * GIB, 2 * GIB])
    r = usage.build_report(client, dt.datetime(2026, 11, 11))
    assert (r.billed_mtd, r.projected, r.storage) == (10 * GIB, 30 * GIB, 2 * GIB)
    assert "DATE '2026-11-01'" in client.executed[0][0]
    assert "region-us" in client.executed[1][0]


def test_discord_error_hides_webhook(monkeypatch):
    import requests

    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://example.invalid/secret-token")
    monkeypatch.setattr(requests, "post", lambda *a, **k: types.SimpleNamespace(ok=False, status_code=404))
    with pytest.raises(RuntimeError) as e:
        usage.send_discord("x")
    assert "secret-token" not in str(e.value)
