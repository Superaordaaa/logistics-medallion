"""Hitungan biaya BigQuery on-demand. Murni Python, tanpa library GCP, supaya bisa dites di CI."""
from __future__ import annotations

import calendar
import datetime as dt
from dataclasses import dataclass

MIB = 1024**2
GIB = 1024**3
TIB = 1024**4

FREE_QUERY_BYTES = TIB           # per bulan
FREE_STORAGE_BYTES = 10 * GIB    # sandbox: jatah seumur hidup, nggak balik walau data dihapus
USD_PER_TIB = 6.25
MIN_BILLED_BYTES = 10 * MIB      # minimum per tabel dan per query
WARN_RATIO = 0.70


def billed_bytes(processed: int, tables: int = 1) -> int:
    """Perkiraan terburuk: dibulatkan ke atas per MiB, minimum 10 MiB per tabel yang dirujuk."""
    rounded = -(-processed // MIB) * MIB
    return max(rounded, MIN_BILLED_BYTES * max(tables, 1))


def project_month_end(billed_mtd: int, now: dt.datetime) -> int:
    """Proyeksi linear. Hari pertama dihitung minimal 1 hari penuh supaya angkanya nggak meledak."""
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    elapsed = max(now.day - 1 + (now - midnight).total_seconds() / 86400, 1.0)
    days = calendar.monthrange(now.year, now.month)[1]
    return int(billed_mtd / elapsed * days)


def simulated_usd(billed: int) -> float:
    """Biaya kalau project ini memakai billing: hanya bytes di atas 1 TiB yang dihitung."""
    return max(billed - FREE_QUERY_BYTES, 0) / TIB * USD_PER_TIB


def human(n: float) -> str:
    for unit, size in (("TiB", TIB), ("GiB", GIB), ("MiB", MIB)):
        if n >= size:
            return f"{n / size:.2f} {unit}"
    return f"{n / 1024:.2f} KiB"


@dataclass(frozen=True)
class Report:
    billed_mtd: int
    projected: int
    storage: int
    queries: int = 0
    small_queries: int = 0   # ditagih minimum 10 MB walau membaca lebih sedikit
    load_jobs: int = 0

    @property
    def warn(self) -> bool:
        return (
            self.projected > WARN_RATIO * FREE_QUERY_BYTES
            or self.storage > WARN_RATIO * FREE_STORAGE_BYTES
        )

    def message(self, now: dt.datetime) -> str:
        return "\n".join([
            f"{'⚠️ Perlu dicek' if self.warn else '✅ Aman'} | BigQuery {now:%Y-%m-%d}",
            f"Query bulan ini: {human(self.billed_mtd)} ({self.billed_mtd / FREE_QUERY_BYTES:.2%} dari 1 TiB)",
            f"Proyeksi akhir bulan: {human(self.projected)} ({self.projected / FREE_QUERY_BYTES:.2%}), "
            f"simulasi biaya ${simulated_usd(self.projected):.2f}",
            f"Storage sekarang: {human(self.storage)} ({self.storage / FREE_STORAGE_BYTES:.2%} dari 10 GiB)",
            f"Job bulan ini: {self.queries:,} query ({self.small_queries:,} kena minimum 10 MB), "
            f"{self.load_jobs:,} load job (gratis)",
        ])
