"""Folder landing di disk lokal atau di GCS (gs://bucket/prefix), untuk image job Fase 6.

Di Cloud Run Jobs tiap langkah jalan di container baru yang dibuang setelah selesai, jadi file hasil `generate`
harus disimpan di luar container (bucket GCS) supaya bisa dibaca langkah `load`.

Loader tetap membaca file lokal: file batch diunduh dulu ke folder sementara. Bukan load_table_from_uri, karena
bronze butuh kolom metadata (_batch_date, _loaded_at, _source_file, ADR-0001) yang tidak bisa ditambahkan oleh
load langsung dari URI. Ukuran file per batch cuma puluhan KB.

Untuk tes lokal: STORAGE_EMULATOR_HOST=http://localhost:4443 (fake-gcs-server).
"""
from __future__ import annotations

from pathlib import Path


def is_gcs(path: str) -> bool:
    return path.startswith("gs://")


def split_uri(uri: str) -> tuple[str, str]:
    """gs://bucket/a/b -> ("bucket", "a/b")."""
    bucket, _, prefix = uri[len("gs://"):].partition("/")
    return bucket, prefix.strip("/")


def _client():
    import os

    from google.cloud import storage

    if os.getenv("STORAGE_EMULATOR_HOST"):
        from google.auth.credentials import AnonymousCredentials
        return storage.Client(project="emulator", credentials=AnonymousCredentials())
    return storage.Client()


def upload_batch(local_root: str, batch_date: str, uri: str) -> list[str]:
    """Unggah <local_root>/<batch_date>/*.csv ke <uri>/<batch_date>/. Return daftar URI."""
    bucket_name, prefix = split_uri(uri)
    bucket = _client().bucket(bucket_name)
    out = []
    for f in sorted((Path(local_root) / batch_date).glob("*.csv")):
        name = "/".join(p for p in (prefix, batch_date, f.name) if p)
        bucket.blob(name).upload_from_filename(str(f), content_type="text/csv")
        out.append(f"gs://{bucket_name}/{name}")
    return out


def download_batch(uri: str, batch_date: str, local_root: str, entities: list[str]) -> str:
    """Unduh <uri>/<batch_date>/<entity>.csv ke <local_root>/<batch_date>/. Return local_root."""
    bucket_name, prefix = split_uri(uri)
    bucket = _client().bucket(bucket_name)
    dest = Path(local_root) / batch_date
    dest.mkdir(parents=True, exist_ok=True)
    for e in entities:
        name = "/".join(p for p in (prefix, batch_date, f"{e}.csv") if p)
        blob = bucket.blob(name)
        if not blob.exists():
            raise FileNotFoundError(f"gs://{bucket_name}/{name} tidak ada (langkah generate belum jalan?)")
        blob.download_to_filename(str(dest / f"{e}.csv"))
    return local_root


def upload_dir(local_dir: str, uri: str) -> list[str]:
    """Unggah semua file di bawah local_dir (rekursif) ke <uri>/<path relatif>. Dipakai telemetri Parquet
    (pings/dt=.../pings.parquet), yang bukan CSV per entitas seperti upload_batch."""
    bucket_name, prefix = split_uri(uri)
    bucket = _client().bucket(bucket_name)
    out = []
    root = Path(local_dir)
    for f in sorted(x for x in root.rglob("*") if x.is_file()):
        name = "/".join(p for p in (prefix, f.relative_to(root).as_posix()) if p)
        bucket.blob(name).upload_from_filename(str(f))
        out.append(f"gs://{bucket_name}/{name}")
    return out


def download_prefix(uri: str, local_dir: str) -> list[Path]:
    """Unduh semua objek di bawah <uri>/ ke local_dir dengan path relatif yang sama. Return file yang diunduh.
    Marker _SUCCESS dari Spark ikut terunduh; pembaca Parquet hanya mengambil *.parquet."""
    bucket_name, prefix = split_uri(uri)
    client = _client()
    out = []
    for blob in client.list_blobs(bucket_name, prefix=f"{prefix}/" if prefix else None):
        if blob.name.endswith("/"):
            continue
        rel = blob.name[len(prefix):].lstrip("/") if prefix else blob.name
        dest = Path(local_dir) / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        blob.download_to_filename(str(dest))
        out.append(dest)
    return out
