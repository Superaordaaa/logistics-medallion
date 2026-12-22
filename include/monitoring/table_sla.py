"""SLA data per tabel gold: tabel sudah dibangun ulang untuk batch ini sebelum jam yang dijanjikan.

Ini SLA *data* (kapan tabel siap dipakai), beda dengan SLA *pengiriman* di `docs/sla.md` bagian 1–3
(seed `route_sla`, truk telat atau tidak).

Target ditulis sekali di dbt (`meta.data_sla.ready_by_wib`, folder gold di `dbt_project.yml`), jadi ikut tampil
di dbt docs. Yang dinilai adalah `run_results.json` dari `dbt build` run ini: status tiap model dan jam selesainya.
Tidak ada query ke warehouse, jadi BigQuery tetap 0 byte.

Batas waktu = tanggal WIB dari `data_interval_end` (hari jalan, H+1 batch) + `ready_by_wib`.
Run yang dinilai lebih dari 24 jam setelah batas (rerun / backfill) dilewati: telatnya disengaja.

  python -m monitoring.table_sla /opt/airflow/dbt/logistics_dwh/target/local local 2026-12-22T23:00:00+00:00
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

WIB = timezone(timedelta(hours=7))
SKIP_AFTER = timedelta(hours=24)


class Miss(NamedTuple):
    model: str
    status: str  # GAGAL | TELAT | TIDAK_DIBANGUN
    detail: str


def _ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def targets(manifest: dict) -> dict[str, str]:
    """{unique_id: "HH:MM"} untuk model yang punya meta.data_sla.ready_by_wib."""
    out = {}
    for uid, n in manifest.get("nodes", {}).items():
        meta = (n.get("config") or {}).get("meta") or n.get("meta") or {}
        ready = (meta.get("data_sla") or {}).get("ready_by_wib")
        if n.get("resource_type") == "model" and ready:
            out[uid] = ready
    return out


def deadline(interval_end: datetime, ready_by_wib: str) -> datetime:
    day = interval_end.astimezone(WIB).date()
    hh, mm = (int(x) for x in ready_by_wib.split(":"))
    return datetime(day.year, day.month, day.day, hh, mm, tzinfo=WIB)


def evaluate(run_results: dict, manifest: dict, interval_end: datetime) -> list[Miss]:
    fresh = (run_results.get("args", {}).get("which") == "build"
             and _ts(run_results["metadata"]["generated_at"]) >= interval_end)
    results = {r["unique_id"]: r for r in run_results.get("results", [])} if fresh else {}
    misses = []
    for uid, ready in sorted(targets(manifest).items()):
        name = uid.split(".")[-1]
        r = results.get(uid)
        if r is None:
            misses.append(Miss(name, "TIDAK_DIBANGUN", "tidak ada di hasil dbt build run ini"))
            continue
        if r["status"] != "success":
            misses.append(Miss(name, "GAGAL", f"status {r['status']}"))
            continue
        done = max(_ts(t["completed_at"]) for t in r["timing"] if t.get("completed_at"))
        due = deadline(interval_end, ready)
        if done > due:
            late = int((done - due).total_seconds() // 60)
            misses.append(Miss(name, "TELAT", f"selesai {done.astimezone(WIB):%H:%M} WIB, batas {ready}, telat {late} menit"))
    return misses


def message(misses: list[Miss], target: str, batch_day: str) -> str:
    lines = [f"⏰ SLA data gold meleset ({target}, jalan {batch_day}): {len(misses)} tabel"]
    lines += [f"- {m.model}: {m.status}, {m.detail}" for m in misses]
    lines.append("Cek: docs/runbook.md bagian 1")
    return "\n".join(lines)


def check(target_dir: str, target: str, interval_end: str, now: datetime | None = None, send=None) -> list[Miss]:
    end = _ts(interval_end)
    now = now or datetime.now(timezone.utc)
    d = Path(target_dir)
    manifest = json.loads((d / "manifest.json").read_text())
    latest = max((deadline(end, r) for r in targets(manifest).values()), default=None)
    if latest and now > latest + SKIP_AFTER:
        print(f"SLA {target}: run untuk batch lama (rerun/backfill), tidak dinilai")
        return []
    path = d / "run_results.json"
    run_results = json.loads(path.read_text()) if path.exists() else {"metadata": {"generated_at": "1970-01-01T00:00:00Z"}}
    misses = evaluate(run_results, manifest, end)
    if misses:
        text = message(misses, target, f"{end.astimezone(WIB):%Y-%m-%d}")
        print(text)
        if send is None and os.getenv("TELEGRAM_BOT_TOKEN"):
            from finops.telegram import send as send  # noqa: PLC0415
        if send:
            send(text)
    else:
        print(f"SLA {target}: {len(targets(manifest))} tabel gold siap sebelum batas")
    return misses


if __name__ == "__main__":
    check(sys.argv[1], sys.argv[2], sys.argv[3])
