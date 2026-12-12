"""Small-config fixture environment for the acceptance tests (doc 09, B10): 500 AMLGentex accounts, a slice of
HI-Small, a synthetic OpenSanctions snapshot, landing in a local folder."""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
import yaml
from faker import Faker

from aml_datagen.sources import amlgentex
from aml_datagen.sources import ibm_presplit
from aml_datagen.sources import opensanctions
from aml_datagen.naming import plant
from aml_datagen.landing import replay
from aml_datagen.landing import staging
from aml_datagen.config import load_config

ROOT = Path(__file__).resolve().parents[2]
IBM_SLICE_ROWS = 600_000
N_ACCOUNTS = 500
N_PLANT = 60


def synthetic_snapshot(path: Path, n_person: int = 1500, n_pep: int = 1500, n_org: int = 600) -> None:
    fake = Faker(["en_US", "de_DE", "sv_SE"])
    fake.seed_instance(7)
    lines = []
    for i in range(n_person + n_pep):
        name = f"{fake.first_name()} {fake.first_name()} {fake.last_name()}"
        topics = ["sanction"] if i < n_person else ["role.pep"]
        lines.append({"id": f"P-{i}", "schema": "Person", "properties": {
            "name": [name], "alias": [f"{fake.first_name()} {fake.last_name()}"] if i % 2 else [],
            "topics": topics, "country": ["ru"]}})
    for i in range(n_org):
        lines.append({"id": f"O-{i}", "schema": "Company", "properties": {
            "name": [f"{fake.last_name()} {fake.word().title()} Holdings"], "alias": [f"{fake.last_name()} Group"],
            "topics": ["sanction"], "country": ["ru"]}})
    lines.append({"id": "V-1", "schema": "Vessel", "properties": {"name": ["Sea Wolf Alpha"]}})
    path.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")


def make_config(tmp: Path, tag: str):
    raw = yaml.safe_load((ROOT / "datagen" / "configs" / "datagen.yaml").read_text())
    raw["paths"] = {"work_dir": str(tmp / "_gen"), "opensanctions_dir": str(tmp / "_gen" / "opensanctions")}
    raw["landing"]["endpoint"] = f"file://{tmp / 'landing'}"
    raw["amlgentex"].update({"n_accounts": N_ACCOUNTS, "total_steps": 40, "shards": 1,
                             "repo_dir": str(ROOT / "AMLGentex"), "experiment_dir": str(tmp / f"aml_test_{tag}")})
    raw["ibm"].update({"raw_dir": str(ROOT / "dataset" / "ibm"), "variants": {"HI-Small": "small"}})
    raw["opensanctions"].update({"s0_date": "2026-01-01", "s1_date": None})
    raw["planting"].update({"n_amlgentex": N_PLANT, "n_ibm_per_variant": N_PLANT})
    shutil.copytree(ROOT / "datagen" / "configs" / "amlgentex" / "aml_demo" / "config", tmp / f"aml_test_{tag}" / "config")
    path = tmp / "gen_config.yaml"
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    return load_config(path)


def build_env(tmp: Path, tag: str):
    cfg = make_config(tmp, tag)
    snap = cfg.opensanctions_dir / "snapshot_date=2026-01-01"
    snap.mkdir(parents=True)
    synthetic_snapshot(snap / opensanctions.FILE_NAME)
    (snap / "meta.json").write_text("{}")
    (snap / "sha256.txt").write_text("x")
    amlgentex.run(cfg, 0)
    ibm_presplit.presplit(cfg, "HI-Small", limit=IBM_SLICE_ROWS)
    plant.build_names(cfg)
    staging.build(cfg)
    return cfg


def _require_inputs():
    if not (ROOT / "AMLGentex" / "scripts" / "generate.py").exists():
        pytest.skip("AMLGentex checkout missing (clone github.com/aidotse/AMLGentex into ./AMLGentex)")
    if not (ROOT / "dataset" / "ibm" / "small" / "HI-Small_Trans.csv").exists():
        pytest.skip("dataset/ibm/small/HI-Small_Trans.csv missing")


@pytest.fixture(scope="session")
def env_a(tmp_path_factory):
    _require_inputs()
    return build_env(tmp_path_factory.mktemp("a"), "a")


@pytest.fixture(scope="session")
def env_b(tmp_path_factory):
    _require_inputs()
    return build_env(tmp_path_factory.mktemp("b"), "b")


@pytest.fixture()
def landing_env(tmp_path_factory):
    """A fresh copy of env A's staging with its own landing folder, for tests that mutate state."""
    _require_inputs()
    return build_env(tmp_path_factory.mktemp("c"), "c")
