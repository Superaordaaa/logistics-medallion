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


class FakeBlob:
    def __init__(self, store, name):
        self.store, self.name = store, name

    def upload_from_filename(self, path, content_type=None):
        self.store[self.name] = open(path, "rb").read()

    def exists(self):
        return self.name in self.store

    def download_to_filename(self, path):
        open(path, "wb").write(self.store[self.name])


class FakeBucket:
    def __init__(self, store):
        self.store = store

    def blob(self, name):
        return FakeBlob(self.store, name)


def test_gcs_landing_roundtrip(monkeypatch, tmp_path):
    from job import landing

    store = {}
    monkeypatch.setattr(landing, "_client", lambda: type("C", (), {"bucket": lambda self, b: FakeBucket(store)})())
    loaded = []
    monkeypatch.setattr("loader.load_bronze.load_file",
                        lambda e, d, landing_dir, target: loaded.append(open(f"{landing_dir}/{d}/{e}.csv").read()))
    assert run.main(["generate", "--date", "2026-12-10", "--landing", "gs://bkt/landing"]) == 0
    assert sorted(store) == [f"landing/2026-12-10/{e}.csv" for e in sorted(run.ENTITIES)]
    assert run.main(["load", "--date", "2026-12-10", "--landing", "gs://bkt/landing", "--target", "bq"]) == 0
    assert len(loaded) == 4 and loaded[-1].startswith("shipment_id,")


def test_load_fails_clearly_when_batch_missing(monkeypatch):
    import pytest

    from job import landing

    monkeypatch.setattr(landing, "_client", lambda: type("C", (), {"bucket": lambda self, b: FakeBucket({})})())
    with pytest.raises(FileNotFoundError, match="generate belum jalan"):
        run.main(["load", "--date", "2026-12-10", "--landing", "gs://bkt/landing"])


def test_split_uri():
    from job.landing import split_uri

    assert split_uri("gs://bkt/a/b/") == ("bkt", "a/b")
    assert split_uri("gs://bkt") == ("bkt", "")


class FakeClient:
    """Fake google.cloud.storage.Client: bucket() + list_blobs() di atas satu dict."""

    def __init__(self, store):
        self.store = store

    def bucket(self, name):
        return FakeBucket(self.store)

    def list_blobs(self, bucket_name, prefix=None):
        return [FakeBlob(self.store, n) for n in sorted(self.store) if prefix is None or n.startswith(prefix)]


def test_telemetry_steps_roundtrip_through_gcs(monkeypatch):
    from job import landing

    store = {}
    monkeypatch.setattr(landing, "_client", lambda: FakeClient(store))
    assert run.main(["telemetry-generate", "--date", "2026-12-10", "--telemetry", "gs://bkt/telemetry"]) == 0
    assert sorted(store) == ["telemetry/pings/dt=2026-12-10/pings.parquet",
                             "telemetry/truth/dt=2026-12-10/truth.parquet"]

    # Output Spark di GCS: satu part + marker _SUCCESS, plus tanggal lain yang tidak boleh ikut terunduh
    store["telemetry_daily/dt=2026-12-10/part-0.parquet"] = b"p"
    store["telemetry_daily/dt=2026-12-10/_SUCCESS"] = b""
    store["telemetry_daily/dt=2026-12-11/part-0.parquet"] = b"x"
    seen = {}

    def fake_load(start, end, target, daily_dir):
        from pathlib import Path
        seen.update(start=start, target=target,
                    files=sorted(p.relative_to(daily_dir).as_posix() for p in Path(daily_dir).rglob("*") if p.is_file()))
        return 30

    monkeypatch.setattr("loader.load_telemetry.load_truck_daily", fake_load)
    assert run.main(["telemetry-load", "--date", "2026-12-10", "--telemetry-daily", "gs://bkt/telemetry_daily",
                     "--target", "bq"]) == 0
    assert seen == {"start": "2026-12-10", "target": "bq",
                    "files": ["dt=2026-12-10/_SUCCESS", "dt=2026-12-10/part-0.parquet"]}


def test_telemetry_load_fails_clearly_when_spark_did_not_run(monkeypatch):
    import pytest

    from job import landing

    monkeypatch.setattr(landing, "_client", lambda: FakeClient({}))
    with pytest.raises(FileNotFoundError, match="Spark telemetry_daily belum jalan"):
        run.main(["telemetry-load", "--date", "2026-12-10", "--telemetry-daily", "gs://bkt/telemetry_daily"])


def test_stream_load_downloads_sink_then_uses_normal_loader(monkeypatch):
    from job import landing

    store = {"stream/truck_window_5m/_spark_metadata/0": b"v1\n",
             "stream/truck_window_5m/dt=2026-12-21/part-0.parquet": b"p"}
    monkeypatch.setattr(landing, "_client", lambda: FakeClient(store))
    seen = {}

    def fake_load(target, sink_dir):
        from pathlib import Path
        seen.update(target=target, files=sorted(p.relative_to(sink_dir).as_posix()
                                                for p in Path(sink_dir).rglob("*") if p.is_file()))
        return 0

    monkeypatch.setattr("loader.load_truck_windows.load_truck_windows", fake_load)
    assert run.main(["stream-load", "--stream-sink", "gs://bkt/stream/truck_window_5m", "--target", "bq"]) == 0
    assert seen == {"target": "bq", "files": ["_spark_metadata/0", "dt=2026-12-21/part-0.parquet"]}
