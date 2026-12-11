"""B2 (run AMLGentex) and B3 (check its output schema against doc 03)."""
from __future__ import annotations

import csv
import hashlib
import json
import shutil
import subprocess
from pathlib import Path

import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import yaml

from aml.datagen.config import Config
from aml.datagen.seeds import step_seed

TEMPLATE_ACCOUNTS = 10_000  # the committed config is tuned for this many accounts

EXPECTED = {
    "tx_log": ["step", "type", "amount", "nameOrig", "nameDest", "bankOrig", "bankDest", "daysInBankOrig",
               "daysInBankDest", "phoneChangesOrig", "phoneChangesDest", "oldbalanceOrig", "oldbalanceDest",
               "newbalanceOrig", "newbalanceDest", "isSAR", "patternID", "modelType"],
    "accounts": ["ACCOUNT_ID", "CUSTOMER_ID", "INIT_BALANCE", "SALARY", "AGE", "CITY", "IS_SAR", "BANK_ID"],
    "alert_models": ["modelID", "type", "accountID", "isMain", "sourceType", "phase"],
    "normal_models": ["modelID", "type", "accountID", "isMain"],
}
# doc 09 section 7, point 3: these three accounts columns have a fixed fallback instead of blocking the pipeline
ADAPTABLE = {"accounts": {"CUSTOMER_ID", "IS_SAR", "BANK_ID"}}


class SchemaMismatch(RuntimeError):
    pass


def shard_id(k: int) -> str:
    return f"s{k:02d}"


def shard_dir(cfg: Config, k: int) -> Path:
    return cfg.work("amlgentex", f"shard={shard_id(k)}")


def shard_seed(cfg: Config, k: int) -> int:
    return step_seed(cfg.master_seed, f"amlgentex:{shard_id(k)}") % (2**31 - 1)


def shard_accounts(cfg: Config, k: int) -> int:
    n = int(cfg.amlgentex["n_accounts"])
    shards = int(cfg.amlgentex["shards"])
    return n // shards + (1 if k < n % shards else 0)


def _scaled(count: str, factor: float) -> str:
    return str(max(1, round(int(count) * factor)))


def _rewrite_csv(path: Path, edit) -> None:
    with path.open(newline="") as fh:
        rows = list(csv.reader(fh))
    edit(rows)
    with path.open("w", newline="") as fh:
        csv.writer(fh, lineterminator="\n").writerows(rows)


def prepare_experiment(cfg: Config, k: int) -> Path:
    """Build repo/experiments/<name>_<shard>/config from this repo's committed seed config.
    Returns the path of data.yaml."""
    src = cfg.root / cfg.amlgentex["experiment_dir"] / "config"
    name = f"{Path(cfg.amlgentex['experiment_dir']).name}_{shard_id(k)}"
    exp = cfg.amlgentex_repo / "experiments" / name
    shutil.rmtree(exp, ignore_errors=True)
    (exp / "config").mkdir(parents=True)
    for f in src.iterdir():
        shutil.copy(f, exp / "config" / f.name)
    n = shard_accounts(cfg, k)
    factor = n / TEMPLATE_ACCOUNTS
    for fname in ("alertPatterns.csv", "normalModels.csv"):
        def scale(rows):
            for r in rows[1:]:
                r[0] = _scaled(r[0], factor)
        _rewrite_csv(exp / "config" / fname, scale)

    def set_accounts(rows):
        rows[1][0] = str(n)
    _rewrite_csv(exp / "config" / "accounts.csv", set_accounts)
    data = exp / "config" / "data.yaml"
    conf = yaml.safe_load(data.read_text())
    conf["general"].update({
        "simulation_name": name, "random_seed": shard_seed(cfg, k),
        "total_steps": int(cfg.amlgentex["total_steps"]), "base_date": cfg.start_date.isoformat(),
    })
    data.write_text(yaml.dump(conf, default_flow_style=False, sort_keys=False))
    return data


def _git_commit(repo: Path) -> str:
    return subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True,
                          check=True).stdout.strip()


def run(cfg: Config, k: int) -> Path:
    """B2 for one shard. Returns the shard folder in work_dir."""
    repo = cfg.amlgentex_repo
    if not (repo / "scripts" / "generate.py").exists():
        raise FileNotFoundError(f"AMLGentex checkout not found at {repo}")
    data = prepare_experiment(cfg, k)
    subprocess.run(["uv", "run", "python", "scripts/generate.py", "--conf_file", str(data)], cwd=repo, check=True)
    exp = data.parent.parent
    out = shard_dir(cfg, k)
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    for sub, files in (("spatial", ["accounts.csv", "alert_models.csv", "normal_models.csv"]),
                       ("temporal", ["tx_log.parquet"])):
        (out / sub).mkdir()
        for f in files:
            shutil.copy(exp / sub / f, out / sub / f)
    shutil.copytree(exp / "config", out / "config")
    conf = yaml.safe_load(data.read_text())
    (out / "run_config.json").write_text(json.dumps({
        "shard_id": shard_id(k), "random_seed": conf["general"]["random_seed"],
        "total_steps": conf["general"]["total_steps"], "start_date": cfg.start_date.isoformat(),
        "n_accounts": shard_accounts(cfg, k), "amlgentex_commit": _git_commit(repo),
        "config": conf,
    }, indent=1, sort_keys=True, default=str) + "\n")
    return out


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


# ------------------------------------------------------------------ B3
def inspect(cfg: Config) -> dict:
    """B3. Compare every shard with the expected columns; write schema_report.md.
    Raises SchemaMismatch for a missing column that has no ready-made fallback."""
    lines = ["# AMLGentex schema report", ""]
    blocking: list[str] = []
    adaptations: list[str] = []
    for k in range(int(cfg.amlgentex["shards"])):
        d = shard_dir(cfg, k)
        lines += [f"## shard {shard_id(k)}", ""]
        tx = pq.read_table(d / "temporal" / "tx_log.parquet")
        steps = tx.column("step").to_pylist()
        found = {"tx_log": (tx.column_names, tx.num_rows,
                            {"types": {f.name: str(f.type) for f in tx.schema}, "step_range": [min(steps), max(steps)]})}
        for name, fname in (("accounts", "accounts.csv"), ("alert_models", "alert_models.csv"),
                            ("normal_models", "normal_models.csv")):
            t = pacsv.read_csv(d / "spatial" / fname)
            found[name] = (t.column_names, t.num_rows, {})
        for name, (cols, rows, extra) in found.items():
            missing = [c for c in EXPECTED[name] if c not in cols]
            extra_cols = [c for c in cols if c not in EXPECTED[name]]
            lines += [f"### {name}: {rows} rows", f"- columns found: {cols}"]
            if extra.get("step_range"):
                lines.append(f"- step range: {extra['step_range']}")
            if extra.get("types"):
                lines.append(f"- types: {extra['types']}")
            lines.append(f"- missing: {missing or 'none'}; extra: {extra_cols or 'none'}")
            for c in missing:
                if c in ADAPTABLE.get(name, set()):
                    adaptations.append(f"{shard_id(k)}/{name}.{c} missing, fallback applied (doc 09 section 7, point 3)")
                else:
                    blocking.append(f"{shard_id(k)}/{name}.{c}")
            lines.append("")
    lines += ["## Verdict", ""]
    lines += [f"- ADAPTATION: {a}" for a in adaptations] or ["- no adaptation needed"]
    lines += [f"- BLOCKING: {b}" for b in blocking] or ["- no blocking mismatch"]
    out = cfg.work("amlgentex")
    out.mkdir(parents=True, exist_ok=True)
    (out / "schema_report.md").write_text("\n".join(lines) + "\n")
    if blocking:
        raise SchemaMismatch(f"missing columns without a fallback: {blocking}; see {out / 'schema_report.md'}")
    return {"adaptations": adaptations, "report": str(out / "schema_report.md")}


def load_accounts(cfg: Config) -> list[tuple[str, int, str | None]]:
    """(shard_id, ACCOUNT_ID, CUSTOMER_ID or None when the column is missing) for every shard."""
    out: list[tuple[str, int, str | None]] = []
    for k in range(int(cfg.amlgentex["shards"])):
        t = pacsv.read_csv(shard_dir(cfg, k) / "spatial" / "accounts.csv")
        ids = t.column("ACCOUNT_ID").to_pylist()
        custs = t.column("CUSTOMER_ID").to_pylist() if "CUSTOMER_ID" in t.column_names else [None] * len(ids)
        out += [(shard_id(k), int(a), c) for a, c in zip(ids, custs)]
    return out
