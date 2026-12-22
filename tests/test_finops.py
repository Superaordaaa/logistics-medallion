import datetime as dt
import sys
import types

import pytest

from finops import bq_guard, telegram, usage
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
        return FakeJob(rows=[types.SimpleNamespace(n=self.values.pop(0), queries=7, small_queries=5, load_jobs=3)] if self.values else [])


    def list_datasets(self):
        return [types.SimpleNamespace(reference="gold")]

    def list_tables(self, dataset):
        return [types.SimpleNamespace(reference="fct"), types.SimpleNamespace(reference="view")]

    def get_table(self, ref):
        return types.SimpleNamespace(num_bytes={"fct": 2 * GIB, "view": None}[ref])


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


def test_build_report():
    client = FakeClient(values=[10 * GIB])
    r = usage.build_report(client, dt.datetime(2026, 11, 11))
    assert (r.billed_mtd, r.projected, r.storage) == (10 * GIB, 30 * GIB, 2 * GIB)
    assert (r.queries, r.small_queries, r.load_jobs) == (7, 5, 3)
    assert "DATE '2026-11-01'" in client.executed[0][0]


@pytest.fixture
def bot(monkeypatch):
    """Bot dengan pemilik 111; mengembalikan daftar (chat_id, text) yang terkirim."""
    sent = []
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "secret-token")
    monkeypatch.setenv("TELEGRAM_USER_ID", "111")
    monkeypatch.setattr(telegram, "call", lambda method, **p: sent.append((p["chat_id"], p["text"])))
    monkeypatch.setattr(telegram, "cost_text", lambda: "LAPORAN")
    return sent


def msg(user_id, chat_type="private", text="/biaya"):
    return {"from": {"id": user_id}, "chat": {"id": user_id, "type": chat_type}, "text": text}


def test_bot_answers_owner(bot):
    telegram.handle(msg(111))
    assert bot == [(111, "LAPORAN")]


@pytest.mark.parametrize("message", [
    msg(222),
    msg(111, chat_type="group"),
    {"chat": {"id": 111, "type": "private"}, "text": "/biaya"},
])
def test_bot_ignores_everyone_else(bot, message):
    telegram.handle(message)
    assert bot == []


def test_bot_survives_report_error(bot, monkeypatch):
    def boom():
        raise ValueError("detail internal")

    monkeypatch.setattr(telegram, "cost_text", boom)
    telegram.handle(msg(111))
    assert len(bot) == 1 and "detail internal" not in bot[0][1]


def test_network_error_hides_token(monkeypatch):
    import requests

    def fail(url, **kw):
        raise requests.ConnectionError(f"gagal ke {url}")

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "secret-token")
    monkeypatch.setattr(requests, "post", fail)
    with pytest.raises(telegram.TelegramError) as e:
        telegram.call("getMe")
    assert "secret-token" not in str(e.value)


def test_report_message_counts_jobs():
    msg = Report(0, 0, 0, queries=120, small_queries=100, load_jobs=48).message(dt.datetime(2026, 12, 22))
    assert "120 query (100 kena minimum 10 MB), 48 load job (gratis)" in msg


def test_usage_sql_counts_loads_and_minimum_billed_queries():
    sql = usage.usage_sql("p")
    assert "job_type IN ('QUERY', 'LOAD')" in sql
    assert "AS load_job_count" in sql and "AS small_query_count" in sql
