"""B8: gather every file that will be dropped into landing, in the landing layout. And B9b: prune."""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
import shutil
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from aml_datagen.sources import amlgentex
from aml_datagen.config import Config

AMLGENTEX_STATIC = ("accounts", "alert_models", "normal_models", "customer_name_seed", "run_config")
IBM_STATIC = ("patterns", "accounts", "entity_name_seed")
CALENDAR = "_calendar.json"


@dataclass(frozen=True)
class Unit:
    """One dataset of one source (and one IBM variant) as it sits in staging."""
    source: str
    dataset: str
    kind: str  # daily | static | snapshot
    variant: str | None = None

    def staging_root(self, cfg: Config) -> Path:
        base = cfg.work("staging", self.source, self.dataset)
        return base / f"variant={self.variant}" if self.variant else base

    def landing_prefix(self, business_date: str) -> str:
        v = f"/variant={self.variant}" if self.variant else ""
        return f"{self.source}/{self.dataset}{v}/business_date={business_date}"

    @property
    def label(self) -> str:
        return f"{self.source}/{self.dataset}" + (f"[{self.variant}]" if self.variant else "")


def _q(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def _write_static(table: pa.Table, root: Path) -> None:
    dest = root / "static"
    shutil.rmtree(dest, ignore_errors=True)
    dest.mkdir(parents=True)
    pq.write_table(table, dest / "part-00000.parquet")


def _concat_shard_csv(cfg: Config, fname: str) -> pa.Table:
    tables = []
    for k in range(int(cfg.amlgentex["shards"])):
        t = pacsv.read_csv(amlgentex.shard_dir(cfg, k) / "spatial" / fname)
        tables.append(t.add_column(0, "shard_id", pa.array([amlgentex.shard_id(k)] * t.num_rows)))
    return pa.concat_tables(tables)


def _run_config_table(cfg: Config) -> pa.Table:
    rows = []
    for k in range(int(cfg.amlgentex["shards"])):
        rc = json.loads((amlgentex.shard_dir(cfg, k) / "run_config.json").read_text())
        rows.append({"shard_id": rc["shard_id"], "random_seed": int(rc["random_seed"]),
                     "total_steps": int(rc["total_steps"]), "start_date": rc["start_date"],
                     "n_accounts": int(rc["n_accounts"]), "amlgentex_commit": rc["amlgentex_commit"],
                     "config_json": json.dumps(rc["config"], sort_keys=True, default=str)})
    return pa.Table.from_pylist(rows)


def build_amlgentex(cfg: Config) -> dict:
    root = cfg.work("staging", "amlgentex")
    start = cfg.start_date.isoformat()
    tx_root = root / "tx_log"
    shutil.rmtree(tx_root, ignore_errors=True)
    tx_root.mkdir(parents=True)
    con = duckdb.connect()
    con.execute(f"SET temp_directory={_q(cfg.work('_duckdb_tmp'))}")
    parts = []
    for k in range(int(cfg.amlgentex["shards"])):
        f = amlgentex.shard_dir(cfg, k) / "temporal" / "tx_log.parquet"
        parts.append(f"SELECT '{amlgentex.shard_id(k)}' AS shard_id, * FROM read_parquet({_q(f)})")
    con.execute(f"CREATE VIEW tx AS {' UNION ALL '.join(parts)}")
    days = [r[0] for r in con.execute(
        f"SELECT DISTINCT CAST(DATE '{start}' + CAST(step AS INTEGER) AS DATE) d FROM tx ORDER BY d").fetchall()]
    for d in days:
        dest = tx_root / f"business_date={d.isoformat()}"
        dest.mkdir()
        con.execute(
            f"COPY (SELECT * FROM tx WHERE CAST(DATE '{start}' + CAST(step AS INTEGER) AS DATE) = DATE '{d}' "
            f"ORDER BY ALL) TO {_q(dest / 'part-00000.parquet')} (FORMAT parquet)")
    total = sum(pq.ParquetFile(p).metadata.num_rows for p in tx_root.glob("*/part-00000.parquet"))
    source_total = con.execute("SELECT count(*) FROM tx").fetchone()[0]
    if total != source_total:
        raise RuntimeError(f"tx_log: daily files hold {total} rows, source has {source_total}")
    for name, fname in (("accounts", "accounts.csv"), ("alert_models", "alert_models.csv"),
                        ("normal_models", "normal_models.csv")):
        _write_static(_concat_shard_csv(cfg, fname), root / name)
    _write_static(pq.read_table(cfg.work("names", "customer_name_seed.parquet")), root / "customer_name_seed")
    _write_static(_run_config_table(cfg), root / "run_config")
    return {"days": [d.isoformat() for d in days], "rows": total}


def build_ibm(cfg: Config) -> dict:
    """Move the B6 partitions into staging (same disk, no copy) and write the static tables per variant."""
    seed = pq.read_table(cfg.work("names", "entity_name_seed.parquet"))
    out: dict[str, list[str]] = {}
    for variant in sorted(cfg.ibm_variants):
        src_root = cfg.work("ibm", variant)
        dst_root = cfg.work("staging", "ibm", "trans", f"variant={variant}")
        dst_root.mkdir(parents=True, exist_ok=True)
        for part in sorted((src_root / "trans").glob("business_date=*")) if (src_root / "trans").exists() else []:
            target = dst_root / part.name
            shutil.rmtree(target, ignore_errors=True)
            shutil.move(str(part), str(target))
        days = sorted(p.name.split("=", 1)[1] for p in dst_root.glob("business_date=*"))
        if not days:
            raise RuntimeError(f"{variant}: no day partitions in staging; run `aml-gen ibm presplit` first")
        out[variant] = days
        for name in ("patterns", "accounts"):
            _write_static(pq.read_table(src_root / f"{name}.parquet"),
                          cfg.work("staging", "ibm", name, f"variant={variant}"))
        mask = pc.equal(seed.column("variant"), variant)
        _write_static(seed.filter(mask), cfg.work("staging", "ibm", "entity_name_seed", f"variant={variant}"))
    return out


def link_snapshots(cfg: Config) -> list[str]:
    done = []
    for key in ("s0_date", "s1_date"):
        date = cfg.raw["opensanctions"].get(key)
        if not date:
            continue
        src = cfg.opensanctions_dir / f"snapshot_date={date}"
        dst = cfg.work("staging", "opensanctions", "snapshot", f"snapshot_date={date}")
        dst.mkdir(parents=True, exist_ok=True)
        for name in ("entities.ftm.json", "meta.json", "sha256.txt"):
            if (dst / name).exists():
                continue
            try:
                os.link(src / name, dst / name)  # same disk: no second 2.6 GB copy
            except OSError:
                shutil.copyfile(src / name, dst / name)
        done.append(str(date))
    return done


def build(cfg: Config) -> dict:
    result = {"amlgentex": build_amlgentex(cfg), "ibm": build_ibm(cfg), "opensanctions": link_snapshots(cfg)}
    calendar = {
        "amlgentex": result["amlgentex"]["days"],
        "ibm": result["ibm"],
        "opensanctions": result["opensanctions"],
    }
    (cfg.work("staging") / CALENDAR).write_text(json.dumps(calendar, indent=1) + "\n")
    return calendar


def load_calendar(cfg: Config) -> dict:
    return json.loads((cfg.work("staging") / CALENDAR).read_text())


def units_for_day(cfg: Config, day: str, snapshot: str | None = None) -> list[tuple[Unit, list[tuple[Path, str]]]]:
    """Everything that is dropped on `day`: (unit, [(local path, file name inside the drop folder)])."""
    cal = load_calendar(cfg)
    out: list[tuple[Unit, list[tuple[Path, str]]]] = []

    def files(folder: Path) -> list[tuple[Path, str]]:
        return [(p, p.name) for p in sorted(folder.glob("*")) if p.is_file()]

    if day in cal["amlgentex"]:
        folder = cfg.work("staging", "amlgentex", "tx_log", f"business_date={day}")
        if folder.exists():
            out.append((Unit("amlgentex", "tx_log", "daily"), files(folder)))
        if day == cal["amlgentex"][0]:
            for name in AMLGENTEX_STATIC:
                out.append((Unit("amlgentex", name, "static"), files(cfg.work("staging", "amlgentex", name, "static"))))
        if day == cfg.start_date.isoformat() and cal["opensanctions"] and snapshot in (None, "S0"):
            s0 = str(cfg.raw["opensanctions"]["s0_date"])
            out.append((Unit("opensanctions", "snapshot", "snapshot"),
                        [(p, p.name) for p in sorted(cfg.work("staging", "opensanctions", "snapshot", f"snapshot_date={s0}").glob("*.json"))
                         if p.name == "entities.ftm.json"]))
    for variant, days in sorted(cal["ibm"].items()):
        if day in days:
            folder = cfg.work("staging", "ibm", "trans", f"variant={variant}", f"business_date={day}")
            if folder.exists():
                out.append((Unit("ibm", "trans", "daily", variant), files(folder)))
        if day == days[0]:
            for name in IBM_STATIC:
                out.append((Unit("ibm", name, "static", variant),
                            files(cfg.work("staging", "ibm", name, f"variant={variant}", "static"))))
    if snapshot == "S1":
        s1 = str(cfg.raw["opensanctions"]["s1_date"])
        out.append((Unit("opensanctions", "snapshot", "snapshot"),
                    [(cfg.work("staging", "opensanctions", "snapshot", f"snapshot_date={s1}", "entities.ftm.json"),
                      "entities.ftm.json")]))
    return out


def all_days(cfg: Config) -> list[str]:
    cal = load_calendar(cfg)
    days = set(cal["amlgentex"])
    for v in cal["ibm"].values():
        days.update(v)
    return sorted(days)
