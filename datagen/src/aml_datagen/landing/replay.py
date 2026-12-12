"""B9 replayer (drop day D into landing) and B9b prune."""
from __future__ import annotations

import datetime as dt
import json
import shutil
from dataclasses import dataclass
from pathlib import Path

from aml_datagen.landing import manifest as mf
from aml_datagen.config import Config
from aml_datagen.landing.store import Store, open_store
from aml_datagen.landing.staging import Unit, all_days, units_for_day


@dataclass(frozen=True)
class DropResult:
    unit: str
    business_date: str
    status: str  # dropped | skipped | redropped
    prefix: str


def _existing_manifest_keys(store: Store, prefix: str) -> list[str]:
    return [k for k in store.list_keys(prefix + "/") if k.endswith("/" + mf.MANIFEST_NAME)]


def drop_unit(store: Store, unit: Unit, files: list[tuple[Path, str]], day: str, redrop: bool = False,
              extra: dict | None = None) -> DropResult:
    prefix = unit.landing_prefix(day)
    base_manifest = f"{prefix}/{mf.MANIFEST_NAME}"
    if store.exists(base_manifest) and not redrop:
        return DropResult(unit.label, day, "skipped", prefix)
    status = "redropped" if store.exists(base_manifest) else "dropped"
    drop_id = mf.new_drop_id()
    folder = f"{prefix}/drop_id={drop_id}" if status == "redropped" else prefix
    for path, name in files:
        store.put_file(f"{folder}/{name}", path)
    manifest = mf.build_manifest(unit.source, unit.dataset, day, files, drop_id,
                                 {**({"variant": unit.variant} if unit.variant else {}), **(extra or {})})
    store.put_bytes(f"{folder}/{mf.MANIFEST_NAME}", mf.dumps(manifest))  # written last
    return DropResult(unit.label, day, status, folder)


def replay_day(cfg: Config, day: str, store: Store | None = None, redrop: bool = False,
               snapshot: str | None = None) -> list[DropResult]:
    store = store or open_store(cfg.landing)
    results = []
    for unit, files in units_for_day(cfg, day, snapshot):
        extra = {}
        if unit.kind == "snapshot":
            date = cfg.raw["opensanctions"]["s1_date" if snapshot == "S1" else "s0_date"]
            extra = {"snapshot_date": str(date)}
        results.append(drop_unit(store, unit, files, day, redrop, extra))
    return results


def replay_range(cfg: Config, start: str, end: str, store: Store | None = None, redrop: bool = False) -> list[DropResult]:
    store = store or open_store(cfg.landing)
    out: list[DropResult] = []
    for day in all_days(cfg):
        if start <= day <= end:
            out += replay_day(cfg, day, store, redrop)
    return out


# ------------------------------------------------------------------ B9b
def _landing_manifests(store: Store, unit: Unit, day: str) -> list[dict]:
    keys = _existing_manifest_keys(store, unit.landing_prefix(day))
    return [json.loads(store.get_bytes(k)) for k in keys]


def prune(cfg: Config, before: str, store: Store | None = None, dry_run: bool = False) -> list[dict]:
    """Delete staging day-partitions with business_date < before, only when landing holds a manifest for exactly
    that day and dataset whose row counts and sha256 match the staging files. Static files, OpenSanctions
    snapshots and dataset/ are never touched."""
    if cfg.keep_after_drop:
        return []
    store = store or open_store(cfg.landing)
    log: list[dict] = []
    roots = [(Unit("amlgentex", "tx_log", "daily"), cfg.work("staging", "amlgentex", "tx_log"))]
    ibm_trans = cfg.work("staging", "ibm", "trans")
    roots += [(Unit("ibm", "trans", "daily", p.name.split("=", 1)[1]), p) for p in sorted(ibm_trans.glob("variant=*"))]
    for unit, root in roots:
        for part in sorted(root.glob("business_date=*")):
            day = part.name.split("=", 1)[1]
            if day >= before:
                continue
            local = {p.name: p for p in part.glob("*") if p.is_file()}
            manifests = _landing_manifests(store, unit, day)
            ok = any(not mf.verify_against(m, local) for m in manifests)
            entry = {"date": day, "dataset": unit.label, "files": len(local),
                     "action": "delete" if ok else "keep (no matching manifest on landing)"}
            if ok and not dry_run:
                shutil.rmtree(part)
            log.append(entry)
    if log and not dry_run:
        with cfg.work("staging", "_pruned.log").open("a") as fh:
            for e in log:
                fh.write(json.dumps({**e, "at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}) + "\n")
    return log
