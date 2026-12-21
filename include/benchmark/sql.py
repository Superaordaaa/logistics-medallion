"""Render query benchmark telemetri untuk tiap engine. Cuma fungsi detik-epoch yang beda."""
from __future__ import annotations

import re
from pathlib import Path

START, END = "2026-11-17", "2026-12-16"   # 30 hari
EPOCH = {
    "postgres": r"extract(epoch from \1)",
    "bigquery": r"unix_seconds(timestamp(\1))",   # Parquet tanpa zona waktu → BigQuery DATETIME
    "spark": r"unix_timestamp(\1)",
}


def render(engine: str, pings: str) -> str:
    sql = (Path(__file__).with_name("telemetry_query.sql")).read_text(encoding="utf-8")
    sql = "\n".join(line for line in sql.splitlines() if not line.startswith("--"))
    return re.sub(r"EPOCH\(([^()]+)\)", EPOCH[engine], sql).replace("{pings}", pings)
