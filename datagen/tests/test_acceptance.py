"""Acceptance tests D1-D12 (doc 09, B10) on the small config."""
from __future__ import annotations

import collections
import hashlib
import json
from pathlib import Path

import duckdb
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest
from scipy.stats import binomtest

from aml_common.names import name_score, normalize_name
from aml_datagen.sources import amlgentex
from aml_datagen.landing import manifest as mf
from aml_datagen.naming import generate as names_faker
from aml_datagen.naming import plant
from aml_datagen.landing import replay
from aml_datagen.landing import staging
from aml_datagen.config import PERTURBATIONS
from aml_datagen.landing.store import LocalStore, open_store

LABEL_COLUMNS = {"isSAR", "patternID", "modelType", "IS_SAR", "Is Laundering"}
ANSWER_DATASETS = {"tx_log", "alert_models", "normal_models", "trans", "patterns",
                   "customer_name_seed", "entity_name_seed", "accounts"}  # amlgentex accounts carries IS_SAR (doc 03)


def tree_hashes(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file() and "run_config" not in p.parts and p.suffix == ".parquet"}


def test_d1_two_runs_give_same_sha256_for_every_staging_file(env_a, env_b):
    a, b = tree_hashes(env_a.work("staging")), tree_hashes(env_b.work("staging"))
    # run_config embeds the experiment folder name and is excluded; everything else must be byte-identical
    assert a.keys() == b.keys() and len(a) > 50
    assert {k: (a[k], b[k]) for k in a if a[k] != b[k]} == {}


def test_d2_amlgentex_schema_matches_the_data_model(env_a):
    result = amlgentex.inspect(env_a)
    assert result["adaptations"] == []


def _all_names_index(cfg):
    return names_faker.load_index(cfg.work("names", "all_names.parquet"))


def test_d3_no_faker_name_resembles_s0(env_a):
    idx = _all_names_index(env_a)
    faker = pq.read_table(env_a.work("names", "faker_names.parquet")).to_pylist()
    assert len(faker) == env_a.amlgentex["n_accounts"]
    assert [r for r in faker if idx.best_score(normalize_name(r["customer_name"]), 0.85) > 0] == []


def test_d4_planted_counts_match_config_and_no_entity_reused(env_a):
    n = env_a.planting["n_amlgentex"]
    cust = pq.read_table(env_a.work("names", "customer_name_seed.parquet")).to_pylist()
    planted = [r for r in cust if r["planted_entity_id"]]
    assert len(planted) == n and len({r["planted_entity_id"] for r in planted}) == n
    ibm = pq.read_table(env_a.work("names", "entity_name_seed.parquet")).to_pylist()
    assert len(ibm) == env_a.planting["n_ibm_per_variant"] * len(env_a.ibm_variants)
    assert len({r["planted_entity_id"] for r in ibm}) == len(ibm)


def test_d5_perturbation_types_are_evenly_distributed(env_a):
    for rows in (pq.read_table(env_a.work("names", f)).to_pylist() for f in ("customer_name_seed.parquet", "entity_name_seed.parquet")):
        counts = collections.Counter(r["perturbation_type"] for r in rows if r["perturbation_type"])
        n = sum(counts.values())
        assert set(counts) == set(PERTURBATIONS)
        assert all(abs(c - n / 6) <= 1 for c in counts.values())


def test_d6_sar_rate_of_planted_accounts_is_independent_of_the_label(env_a):
    accounts = pacsv.read_csv(amlgentex.shard_dir(env_a, 0) / "spatial" / "accounts.csv").to_pylist()
    sar = {int(a["ACCOUNT_ID"]): bool(a["IS_SAR"]) for a in accounts}
    cust = pq.read_table(env_a.work("names", "customer_name_seed.parquet")).to_pylist()
    planted = [r["ACCOUNT_ID"] for r in cust if r["planted_entity_id"]]
    k, n, p = sum(sar[a] for a in planted), len(planted), sum(sar.values()) / len(sar)
    assert binomtest(k, n, p).pvalue > 0.05


def _candidates(cfg):
    return {r["entity_id"]: r for r in pq.read_table(cfg.work("names", "candidates.parquet")).to_pylist()}


def test_d7_exact_scores_one_and_the_others_differ_from_the_original(env_a):
    cands = _candidates(env_a)
    rows = (pq.read_table(env_a.work("names", "customer_name_seed.parquet")).to_pylist()
            + [dict(r, customer_name=r["entity_name"]) for r in pq.read_table(env_a.work("names", "entity_name_seed.parquet")).to_pylist()])
    for r in rows:
        if not r["planted_entity_id"]:
            continue
        original = cands[r["planted_entity_id"]]["name"]
        if r["perturbation_type"] == "EXACT":
            assert name_score(r["customer_name"], original) == 1.0
        else:
            assert r["customer_name"] != original


def test_d8_ibm_entity_type_matches_planted_kind(env_a):
    cands = _candidates(env_a)
    types = dict(plant.ibm_entity_types(env_a, "HI-Small"))
    for r in pq.read_table(env_a.work("names", "entity_name_seed.parquet")).to_pylist():
        t, kind = types[r["entity_id"]], cands[r["planted_entity_id"]]["entity_kind"]
        assert (t in plant.PERSON_TYPES and kind == "PERSON") or (t in plant.ORG_TYPES and kind == "ORG")
        assert t not in plant.NEVER_PLANTED


def test_d9_daily_rows_add_up_to_the_source_rows(env_a):
    con = duckdb.connect()
    tx = con.execute(f"SELECT count(*) FROM read_parquet('{env_a.work('staging', 'amlgentex', 'tx_log')}/*/*.parquet')").fetchone()[0]
    assert tx == pq.ParquetFile(amlgentex.shard_dir(env_a, 0) / "temporal" / "tx_log.parquet").metadata.num_rows
    ibm = con.execute(f"SELECT count(*) FROM read_parquet('{env_a.work('staging', 'ibm', 'trans', 'variant=HI-Small')}/*/*.parquet')").fetchone()[0]
    report = json.loads(env_a.work("ibm", "HI-Small", "presplit_report.json").read_text())
    assert ibm == report["source_rows"] == report["partition_rows"]


def test_d10_manifest_matches_files_and_rerun_does_not_overwrite(landing_env):
    cfg = landing_env
    store = open_store(cfg.landing)
    day = cfg.start_date.isoformat()
    first = replay.replay_day(cfg, day, store)
    assert first and all(r.status == "dropped" for r in first)
    for r in first:
        manifest = json.loads(store.get_bytes(f"{r.prefix}/_manifest.json"))
        local = {p.name: p for p in (store.root / r.prefix).iterdir() if p.name != "_manifest.json"}
        assert mf.verify_against(manifest, local) == []
    before = {k: store.get_bytes(k) for k in store.list_keys("")}
    again = replay.replay_day(cfg, day, store)
    assert all(r.status == "skipped" for r in again)
    assert {k: store.get_bytes(k) for k in store.list_keys("")} == before
    redo = replay.replay_day(cfg, day, store, redrop=True)
    assert all(r.status == "redropped" and "drop_id=" in r.prefix for r in redo)
    assert {k: store.get_bytes(k) for k in before} == before  # originals untouched


def test_d11_no_label_columns_outside_answer_datasets(env_a):
    for path in env_a.work("staging").rglob("*.parquet"):
        rel = path.relative_to(env_a.work("staging")).parts
        cols = set(pq.ParquetFile(path).schema_arrow.names)
        if cols & LABEL_COLUMNS:
            assert rel[1] in ANSWER_DATASETS, f"{rel} carries label columns {cols & LABEL_COLUMNS}"
    for ds in ("run_config",):
        assert not set(pq.ParquetFile(next(env_a.work("staging", "amlgentex", ds).rglob("*.parquet"))).schema_arrow.names) & LABEL_COLUMNS


def test_d12_prune_deletes_only_days_with_a_matching_manifest(landing_env):
    cfg = landing_env
    store = open_store(cfg.landing)
    days = staging.all_days(cfg)
    dropped = days[:3]
    for d in dropped:
        replay.replay_day(cfg, d, store)
    before = tree_hashes(cfg.work("staging"))
    log = replay.prune(cfg, before=days[6], store=store, dry_run=True)
    assert tree_hashes(cfg.work("staging")) == before and log  # dry run changes nothing
    replay.prune(cfg, before=days[6], store=store)
    after = tree_hashes(cfg.work("staging"))
    gone = set(before) - set(after)
    assert gone and all(any(f"business_date={d}" in k for d in dropped) for k in gone)
    assert all(("static" in k) or ("business_date=" in k) for k in after)
    assert any("static" in k for k in after)  # static files stay
    for d in days[3:6]:  # no manifest on landing: kept
        assert any(f"business_date={d}" in k for k in after) or all(f"business_date={d}" not in k for k in before)
