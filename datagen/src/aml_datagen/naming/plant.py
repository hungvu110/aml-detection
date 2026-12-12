"""B6b (choose IBM entities) and B7 (plant sanctions names and alter them)."""
from __future__ import annotations

import json
import os
import random
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from aml_datagen.naming import perturb
from aml_datagen.config import PERTURBATIONS, Config
from aml_datagen.seeds import step_rng

PERSON_TYPES = ("Individual", "Sole Proprietorship")
ORG_TYPES = ("Corporation", "Partnership")
NEVER_PLANTED = ("Direct", "Country")

CUSTOMER_SEED_SCHEMA = pa.schema([
    ("shard_id", pa.string()), ("ACCOUNT_ID", pa.int64()), ("customer_name", pa.string()),
    ("planted_entity_id", pa.string()), ("planted_snapshot_date", pa.string()), ("perturbation_type", pa.string()),
])
ENTITY_SEED_SCHEMA = pa.schema([
    ("variant", pa.string()), ("entity_id", pa.string()), ("entity_name", pa.string()),
    ("planted_entity_id", pa.string()), ("planted_snapshot_date", pa.string()), ("perturbation_type", pa.string()),
])


def largest_remainder(total: int, weights: dict[str, float]) -> dict[str, int]:
    """Split `total` into integer counts proportional to weights (counts differ by at most 1 when equal)."""
    s = sum(weights.values())
    raw = {k: total * w / s for k, w in weights.items()}
    out = {k: int(v) for k, v in raw.items()}
    for k in sorted(raw, key=lambda k: (-(raw[k] - out[k]), k))[: total - sum(out.values())]:
        out[k] += 1
    return out


def _sequence(counts: dict[str, int], rng: random.Random) -> list[str]:
    seq = [k for k in sorted(counts) for _ in range(counts[k])]
    rng.shuffle(seq)
    return seq


@dataclass(frozen=True)
class Planted:
    unit: object
    entity_id: str
    name: str
    perturbation: str


def plant_units(
    units: list, kinds: list[str], candidates: list[dict], cfg: Config, step: str, used: set[str],
) -> list[Planted]:
    """Give every unit a different OpenSanctions candidate of its kind and an altered name.
    `kinds[i]` is PERSON/ORG for units[i]. `used` is updated so a candidate is never reused within one source."""
    n = len(units)
    mix = cfg.planting["perturbation_mix"]
    topic_mix = cfg.planting["topic_mix"]
    ptypes = _sequence(largest_remainder(n, {k: mix[k] for k in PERTURBATIONS}), step_rng(cfg.master_seed, step, "ptype"))
    # topic_mix splits the PERSON units; OpenSanctions has no PEP organisations, so every ORG is a sanction
    n_person = sum(1 for k in kinds if k == "PERSON")
    person_topics = iter(_sequence(largest_remainder(n_person, dict(topic_mix)), step_rng(cfg.master_seed, step, "topic")))
    topics = [next(person_topics) if k == "PERSON" else "sanction" for k in kinds]
    pools: dict[tuple[str, str], list[dict]] = {}
    for c in candidates:
        pools.setdefault((c["entity_kind"], c["topic_group"]), []).append(c)
    for key, pool in pools.items():
        pool.sort(key=lambda c: c["entity_id"])
        step_rng(cfg.master_seed, step, "pool", *key).shuffle(pool)
    first_free = {key: 0 for key in pools}
    out: list[Planted] = []
    for i, unit in enumerate(units):
        key = (kinds[i], topics[i])
        pool = pools.get(key, [])
        rng = step_rng(cfg.master_seed, step, "unit", i)
        while first_free.get(key, 0) < len(pool) and pool[first_free[key]]["entity_id"] in used:
            first_free[key] += 1
        chosen = None
        for cand in pool[first_free.get(key, 0):]:
            if cand["entity_id"] in used:
                continue
            name = perturb.apply(ptypes[i], cand["name"], rng, list(cand["aliases"]))
            if name is not None:
                chosen = (cand, name)
                break
        if chosen is None:
            raise RuntimeError(f"{step}: no candidate left for kind={key[0]} topic={key[1]} perturbation={ptypes[i]}")
        used.add(chosen[0]["entity_id"])
        out.append(Planted(unit, chosen[0]["entity_id"], chosen[1], ptypes[i]))
    return out


# ------------------------------------------------------------------ B6b: IBM selection
def ibm_entity_types(cfg: Config, variant: str) -> list[tuple[str, str]]:
    """(entity_id, entity_type) for every distinct entity of a variant, sorted by entity id."""
    path = cfg.work("ibm", variant, "accounts.parquet")
    con = duckdb.connect()
    rows = con.execute(
        "SELECT \"Entity ID\" AS id, regexp_extract(\"Entity Name\", '^(.*?) #[0-9]+$', 1) AS t "
        f"FROM (SELECT DISTINCT \"Entity ID\", \"Entity Name\" FROM read_parquet('{path}')) ORDER BY id"
    ).fetchall()
    return [(r[0], r[1]) for r in rows]


def plan_ibm_quota(n: int, person_eligible: int, org_eligible: int) -> tuple[int, int]:
    """How many PERSON and ORG names to plant: proportional to eligible entities; when one group is short
    take all of it and give the rest to the other (doc 09 section 7, point 2)."""
    total = person_eligible + org_eligible
    if total == 0:
        return 0, 0
    n_person = min(round(n * person_eligible / total), person_eligible)
    n_org = min(n - n_person, org_eligible)
    n_person = min(n - n_org, person_eligible)
    return n_person, n_org


def select_ibm_entities(cfg: Config, variant: str, n: int) -> tuple[list[dict], dict]:
    """B6b. Pick entities at random from the seed, without looking at any label."""
    entities = ibm_entity_types(cfg, variant)
    counts: dict[str, int] = {}
    for _, t in entities:
        counts[t] = counts.get(t, 0) + 1
    persons = [e for e in entities if e[1] in PERSON_TYPES]
    orgs = [e for e in entities if e[1] in ORG_TYPES]
    n_person, n_org = plan_ibm_quota(n, len(persons), len(orgs))
    rng = step_rng(cfg.master_seed, "ibm_select", variant)
    chosen = [(e, "PERSON") for e in rng.sample(persons, n_person)] + [(e, "ORG") for e in rng.sample(orgs, n_org)]
    chosen.sort(key=lambda x: x[0][0])
    rows = [{"variant": variant, "entity_id": e[0], "entity_type": e[1], "entity_kind": kind} for e, kind in chosen]
    report = {"variant": variant, "counts_by_type": counts, "requested": n,
              "selected": len(rows), "person": n_person, "org": n_org, "shortfall": n - len(rows)}
    return rows, report


# ------------------------------------------------------------------ B7
def split_across_shards(n: int, shard_sizes: dict[str, int]) -> dict[str, int]:
    return largest_remainder(n, {k: float(v) for k, v in shard_sizes.items()})


def build_amlgentex_seed(
    cfg: Config, accounts: list[tuple[str, int, str | None]], faker_names: dict[tuple[str, int], str],
    candidates: list[dict], s0_date: str,
) -> pa.Table:
    """customer_name_seed: every account; planted units get an altered OpenSanctions name.
    The unit of planting is the customer (or the account when there is no CUSTOMER_ID)."""
    units_by_shard: dict[str, list[tuple]] = {}
    for shard, acc, cust in accounts:
        unit = (shard, cust if cust is not None else f"acct:{acc}")
        units_by_shard.setdefault(shard, [])
        if unit not in units_by_shard[shard]:
            units_by_shard[shard].append(unit)
    quotas = split_across_shards(int(cfg.planting["n_amlgentex"]), {s: len(u) for s, u in units_by_shard.items()})
    chosen_units: list[tuple] = []
    for shard in sorted(units_by_shard):
        rng = step_rng(cfg.master_seed, "plant_amlgentex_select", shard)
        chosen_units += rng.sample(sorted(units_by_shard[shard], key=str), quotas[shard])
    chosen_units.sort(key=str)
    used: set[str] = set()
    planted = plant_units(chosen_units, ["PERSON"] * len(chosen_units), candidates, cfg, "plant_amlgentex", used)
    by_unit = {p.unit: p for p in planted}
    rows = []
    for shard, acc, cust in accounts:
        unit = (shard, cust if cust is not None else f"acct:{acc}")
        p = by_unit.get(unit)
        rows.append({
            "shard_id": shard, "ACCOUNT_ID": int(acc),
            "customer_name": p.name if p else faker_names[(shard, int(acc))],
            "planted_entity_id": p.entity_id if p else None,
            "planted_snapshot_date": s0_date if p else None,
            "perturbation_type": p.perturbation if p else None,
        })
    return pa.Table.from_pylist(rows, schema=CUSTOMER_SEED_SCHEMA)


def build_ibm_seed(cfg: Config, candidates: list[dict], s0_date: str) -> tuple[pa.Table, list[dict]]:
    """entity_name_seed for all configured variants (planted entities only), plus per-variant B6b reports."""
    n = int(cfg.planting["n_ibm_per_variant"])
    used: set[str] = set()  # one OpenSanctions entity is planted at most once in the whole IBM source
    rows: list[dict] = []
    reports: list[dict] = []
    for variant in sorted(cfg.ibm_variants):
        selection, report = select_ibm_entities(cfg, variant, n)
        reports.append(report)
        planted = plant_units(selection, [s["entity_kind"] for s in selection], candidates, cfg,
                              f"plant_ibm:{variant}", used)
        for p in planted:
            rows.append({"variant": variant, "entity_id": p.unit["entity_id"], "entity_name": p.name,
                         "planted_entity_id": p.entity_id, "planted_snapshot_date": s0_date,
                         "perturbation_type": p.perturbation})
    return pa.Table.from_pylist(rows, schema=ENTITY_SEED_SCHEMA), reports


def write_outputs(cfg: Config, customer_seed: pa.Table | None, entity_seed: pa.Table, reports: list[dict]) -> None:
    d = cfg.work("names")
    d.mkdir(parents=True, exist_ok=True)
    if customer_seed is not None:
        pq.write_table(customer_seed, d / "customer_name_seed.parquet")
    pq.write_table(entity_seed, d / "entity_name_seed.parquet")
    (d / "ibm_selection_report.json").write_text(json.dumps(reports, indent=1, sort_keys=True) + "\n")


# ------------------------------------------------------------------ `aml-gen names build`
def build_names(cfg: Config) -> dict:
    """B4 + B5 + B6b + B7. Needs S0 pinned, AMLGentex generated and the IBM accounts converted (B6)."""
    from aml_datagen.sources import amlgentex
    from aml_datagen.naming import generate as names_faker
    from aml_datagen.sources import opensanctions

    names_dir = cfg.work("names")
    cand_path = names_dir / "candidates.parquet"
    all_path = names_dir / "all_names.parquet"
    if not (cand_path.exists() and all_path.exists()):
        opensanctions.build_candidates(cfg)
    candidates = pq.read_table(cand_path).to_pylist()
    s0_date = str(cfg.raw["opensanctions"]["s0_date"])

    accounts = amlgentex.load_accounts(cfg)
    index = names_faker.load_index(all_path)
    faker = names_faker.generate_names(cfg, accounts, index, workers=min(16, os.cpu_count() or 1))
    pq.write_table(faker, names_dir / "faker_names.parquet")
    faker_by_account = {(r["shard_id"], r["account_id"]): r["customer_name"] for r in faker.to_pylist()}

    customer_seed = build_amlgentex_seed(cfg, accounts, faker_by_account, candidates, s0_date)
    entity_seed, reports = build_ibm_seed(cfg, candidates, s0_date)
    write_outputs(cfg, customer_seed, entity_seed, reports)
    return {"amlgentex_accounts": customer_seed.num_rows, "ibm_planted": entity_seed.num_rows, "ibm": reports}
