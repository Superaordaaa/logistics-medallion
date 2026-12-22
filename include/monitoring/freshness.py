"""Alert Telegram kalau bronze telat (hasil `dbt source freshness`).

Dipanggil DAG `logistics_medallion` setelah `dbt source freshness` per target. Pesan cuma dikirim kalau ada
source berstatus warn/error. Source dengan `meta: {alert: false}` (stream yang dinyalakan manual) dilewati,
supaya alert nggak bunyi tiap hari lalu diabaikan.

  python -m monitoring.freshness /opt/airflow/dbt/logistics_dwh/target/local local
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import NamedTuple

STALE = {"warn", "error", "runtime error"}


class Stale(NamedTuple):
    source: str
    status: str
    hours: float | None


def stale_sources(sources: dict, manifest: dict) -> list[Stale]:
    meta = {uid: (s.get("meta") or {}) for uid, s in manifest.get("sources", {}).items()}
    out = []
    for r in sources.get("results", []):
        uid = r["unique_id"]
        if r["status"] not in STALE or meta.get(uid, {}).get("alert") is False:
            continue
        ago = r.get("max_loaded_at_time_ago_in_s")
        out.append(Stale(uid.split(".", 2)[-1], r["status"], round(ago / 3600, 1) if ago is not None else None))
    return sorted(out, key=lambda s: (s.status == "warn", s.source))  # error dulu, baru warn


def message(rows: list[Stale], target: str) -> str:
    lines = [f"⚠️ Bronze telat ({target}): {len(rows)} source"]
    for s in rows:
        age = f"{s.hours} jam" if s.hours is not None else "gagal dicek"
        lines.append(f"- {s.source}: {s.status.upper()}, load terakhir {age} lalu")
    lines.append("Cek: docs/runbook.md bagian 1")
    return "\n".join(lines)


def check(target_dir: str, target: str, send=None) -> list[Stale]:
    d = Path(target_dir)
    rows = stale_sources(json.loads((d / "sources.json").read_text()), json.loads((d / "manifest.json").read_text()))
    if rows:
        text = message(rows, target)
        print(text)
        if send is None and os.getenv("TELEGRAM_BOT_TOKEN"):
            from finops.telegram import send as send  # noqa: PLC0415 (token cuma perlu kalau ada yang telat)
        if send:
            send(text)
    else:
        print(f"freshness {target}: semua source segar")
    return rows


if __name__ == "__main__":
    check(sys.argv[1], sys.argv[2])
