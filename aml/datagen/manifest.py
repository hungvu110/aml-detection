"""Build and verify `_manifest.json` (doc 09, B9)."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq

SCHEMA_VERSION = "1"
MANIFEST_NAME = "_manifest.json"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def file_entry(path: Path, rel: str) -> dict:
    rows = pq.ParquetFile(path).metadata.num_rows if path.suffix == ".parquet" else None
    return {"path": rel, "rows": rows, "sha256": sha256_file(path)}


def new_drop_id(now: dt.datetime | None = None) -> str:
    return (now or dt.datetime.now(dt.timezone.utc)).strftime("%Y%m%dT%H%M%SZ")


def build_manifest(source: str, dataset: str, business_date: str, files: list[tuple[Path, str]],
                   drop_id: str | None = None, extra: dict | None = None) -> dict:
    entries = [file_entry(p, rel) for p, rel in sorted(files, key=lambda x: x[1])]
    parquet_rows = [e["rows"] for e in entries if e["rows"] is not None]
    now = dt.datetime.now(dt.timezone.utc)
    m = {
        "source": source, "dataset": dataset, "business_date": business_date,
        "drop_id": drop_id or new_drop_id(now), "schema_version": SCHEMA_VERSION,
        "files": entries, "total_rows": sum(parquet_rows) if parquet_rows else None,
        "dropped_at": now.isoformat(timespec="seconds").replace("+00:00", "Z"),
    }
    m.update(extra or {})
    return m


def dumps(manifest: dict) -> bytes:
    return (json.dumps(manifest, indent=2) + "\n").encode()


@dataclass(frozen=True)
class Mismatch:
    path: str
    reason: str


def verify_against(manifest: dict, files: dict[str, Path]) -> list[Mismatch]:
    """Compare a manifest with local files {relative path: path}. Empty list = match."""
    problems: list[Mismatch] = []
    listed = {e["path"]: e for e in manifest["files"]}
    for rel, entry in listed.items():
        p = files.get(rel)
        if p is None or not p.exists():
            problems.append(Mismatch(rel, "missing"))
            continue
        if sha256_file(p) != entry["sha256"]:
            problems.append(Mismatch(rel, "sha256 differs"))
        elif entry["rows"] is not None and pq.ParquetFile(p).metadata.num_rows != entry["rows"]:
            problems.append(Mismatch(rel, "row count differs"))
    for rel in files.keys() - listed.keys():
        problems.append(Mismatch(rel, "not in manifest"))
    return problems
