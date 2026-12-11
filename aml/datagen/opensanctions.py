"""B1 (pin a snapshot) and B4 (candidate list) for OpenSanctions FollowTheMoney JSON."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import urllib.request
from pathlib import Path
from typing import Iterator

import pyarrow as pa
import pyarrow.parquet as pq

from aml.common.names import block_key, is_latin_script, normalize_name
from aml.datagen.config import Config, set_config_value

BULK_BASE = "https://data.opensanctions.org/datasets/latest/{dataset}/index.json"
FILE_NAME = "entities.ftm.json"
TERMS_URL = "https://www.opensanctions.org/docs/commercial/exemption/"
PERSON_SCHEMAS = {"Person"}
ORG_SCHEMAS = {"Organization", "Company", "LegalEntity"}
MIN_LEN, MAX_LEN, MIN_WORDS = 5, 60, 2
CHUNK = 1 << 20


def snapshot_dir(cfg: Config, snapshot_date: str) -> Path:
    return cfg.opensanctions_dir / f"snapshot_date={snapshot_date}"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(CHUNK):
            h.update(chunk)
    return h.hexdigest()


def _fetch_index(dataset: str) -> dict:
    with urllib.request.urlopen(BULK_BASE.format(dataset=dataset), timeout=60) as resp:
        return json.load(resp)


def _download(url: str, dest: Path) -> None:
    """Resumable download into dest (via dest.part)."""
    part = dest.with_suffix(dest.suffix + ".part")
    done = part.stat().st_size if part.exists() else 0
    req = urllib.request.Request(url, headers={"Range": f"bytes={done}-"} if done else {})
    with urllib.request.urlopen(req, timeout=120) as resp:
        if done and resp.status != 206:  # server ignored the range: start over
            done = 0
        with part.open("ab" if done else "wb") as out:
            while chunk := resp.read(CHUNK):
                out.write(chunk)
    part.rename(dest)


def pin(cfg: Config, which: str = "S0") -> Path:
    """Download (once) and lock snapshot S0 or S1. Returns the snapshot folder."""
    if which not in ("S0", "S1"):
        raise ValueError("snapshot must be S0 or S1")
    key = "s0_date" if which == "S0" else "s1_date"
    locked = cfg.raw["opensanctions"].get(key)
    if locked:
        folder = snapshot_dir(cfg, str(locked))
        data = folder / FILE_NAME
        if data.exists() and (folder / "sha256.txt").exists():
            expected = (folder / "sha256.txt").read_text().split()[0]
            if sha256_file(data) != expected:
                raise RuntimeError(f"{data} does not match sha256.txt")
            return folder  # nothing to download
    dataset = cfg.raw["opensanctions"]["dataset"]
    index = _fetch_index(dataset)
    version = index["version"]
    export_date = dt.datetime.strptime(version[:8], "%Y%m%d").date().isoformat()
    if which == "S1":
        s0 = cfg.raw["opensanctions"].get("s0_date")
        if not s0 or export_date <= str(s0):
            raise RuntimeError(f"S1 must be newer than S0 ({s0}); the latest export is {export_date}")
    elif locked and str(locked) != export_date:
        raise RuntimeError(f"s0_date is locked to {locked} but its folder is missing and the latest export is "
                           f"{export_date}; restore the folder or unlock s0_date")
    folder = snapshot_dir(cfg, export_date)
    folder.mkdir(parents=True, exist_ok=True)
    resource = next(r for r in index["resources"] if r["name"] == FILE_NAME)
    data = folder / FILE_NAME
    if not data.exists():
        _download(resource["url"], data)
    digest = sha256_file(data)
    (folder / "sha256.txt").write_text(f"{digest}  {FILE_NAME}\n")
    meta = {
        "url": resource["url"], "dataset": dataset, "version": version,
        "download_date": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "format": "FollowTheMoney JSON (entities.ftm.json)", "size_bytes": data.stat().st_size,
        "terms": f"Free use is for non-commercial purposes only, see {TERMS_URL}",
    }
    (folder / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
    set_config_value(cfg.path, key, export_date)
    return folder


def iter_entities(path: Path) -> Iterator[dict]:
    """Stream the FollowTheMoney JSON-lines file."""
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                yield json.loads(line)


def _topic_group(topics: list[str]) -> str | None:
    if any(t.startswith("sanction") for t in topics):
        return "sanction"
    if "role.pep" in topics:
        return "pep"
    return None


def _usable(name: str) -> bool:
    return MIN_LEN <= len(name) <= MAX_LEN and len(name.split()) >= MIN_WORDS and is_latin_script(name)


CANDIDATE_SCHEMA = pa.schema([
    ("entity_id", pa.string()), ("entity_kind", pa.string()), ("name", pa.string()),
    ("aliases", pa.list_(pa.string())), ("topics", pa.list_(pa.string())),
    ("countries", pa.list_(pa.string())), ("topic_group", pa.string()), ("name_norm", pa.string()),
])
ALLNAMES_SCHEMA = pa.schema([("entity_id", pa.string()), ("name_norm", pa.string()), ("block", pa.string())])


def build_candidates(cfg: Config, snapshot_path: Path | None = None) -> tuple[Path, Path]:
    """B4. One pass over S0. Writes candidates.parquet (plantable entities) and
    all_names.parquet (every name and alias of every entity, normalised, for the B5 collision filter)."""
    if snapshot_path is None:
        folder = snapshot_dir(cfg, str(cfg.raw["opensanctions"]["s0_date"]))
        snapshot_path = folder / FILE_NAME
    out_dir = cfg.work("names")
    out_dir.mkdir(parents=True, exist_ok=True)
    cand_rows: list[dict] = []
    all_rows: dict[str, list] = {"entity_id": [], "name_norm": [], "block": []}
    seen: set[tuple[str, str]] = set()
    for ent in iter_entities(snapshot_path):
        props = ent.get("properties", {})
        names = list(props.get("name", [])) + list(props.get("alias", []))
        eid = ent["id"]
        for n in names:
            norm = normalize_name(n)
            if norm and (eid, norm) not in seen:
                seen.add((eid, norm))
                all_rows["entity_id"].append(eid)
                all_rows["name_norm"].append(norm)
                all_rows["block"].append(block_key(norm))
        schema = ent.get("schema")
        kind = "PERSON" if schema in PERSON_SCHEMAS else "ORG" if schema in ORG_SCHEMAS else None
        group = _topic_group(props.get("topics", []))
        if kind is None or group is None or not props.get("name"):
            continue
        name = max(props["name"], key=lambda s: (_usable(s), -len(s)))  # prefer a usable primary name
        if not _usable(name):
            continue
        norm = normalize_name(name)
        if not norm:
            continue
        aliases = [a for a in props.get("alias", []) if _usable(a) and a != name]
        cand_rows.append({
            "entity_id": eid, "entity_kind": kind, "name": name, "aliases": sorted(set(aliases)),
            "topics": sorted(props.get("topics", [])), "countries": sorted(props.get("country", [])),
            "topic_group": group, "name_norm": norm,
        })
        if len(seen) > 20_000_000:  # keep the dedupe set bounded
            seen.clear()
    cand_rows.sort(key=lambda r: r["entity_id"])
    cand_path, all_path = out_dir / "candidates.parquet", out_dir / "all_names.parquet"
    pq.write_table(pa.Table.from_pylist(cand_rows, schema=CANDIDATE_SCHEMA), cand_path)
    pq.write_table(pa.Table.from_pydict(all_rows, schema=ALLNAMES_SCHEMA), all_path)
    return cand_path, all_path
