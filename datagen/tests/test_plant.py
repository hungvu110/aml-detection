import collections

import pytest

from aml_datagen.config import PERTURBATIONS, load_config
from aml_datagen.naming.plant import largest_remainder, plan_ibm_quota, plant_units

CFG = load_config("datagen/configs/datagen.yaml")


def make_candidates(n_person=400, n_org=100):
    out = []
    for i in range(n_person):
        out.append({"entity_id": f"P{i}", "entity_kind": "PERSON", "name": f"Viktor Sergeevich Muller{i}x",
                    "aliases": [f"Vik Mueller{i}"] if i % 2 else [], "topic_group": "sanction" if i % 3 else "pep"})
    for i in range(n_org):
        out.append({"entity_id": f"O{i}", "entity_kind": "ORG", "name": f"Volga Trading Company {i}",
                    "aliases": [f"Volga Co {i}"], "topic_group": "sanction"})
    return out


def test_largest_remainder_splits_evenly_within_one():
    c = largest_remainder(500, {k: 1 for k in PERTURBATIONS})
    assert sum(c.values()) == 500 and max(c.values()) - min(c.values()) <= 1


def test_plan_ibm_quota_takes_all_of_a_short_group_and_gives_rest_to_other():
    assert plan_ibm_quota(500, 5_000, 5_000) == (250, 250)
    assert plan_ibm_quota(500, 10, 10) == (10, 10)
    assert plan_ibm_quota(500, 10_000, 3) == (500, 0)
    assert plan_ibm_quota(500, 100, 100) == (100, 100)
    assert plan_ibm_quota(500, 2, 3) == (2, 3)


def test_plant_units_never_reuses_an_entity_and_covers_all_perturbations():
    units = list(range(60))
    kinds = ["PERSON"] * 40 + ["ORG"] * 20
    used: set[str] = set()
    out = plant_units(units, kinds, make_candidates(), CFG, "t", used)
    assert len({p.entity_id for p in out}) == 60 == len(used)
    counts = collections.Counter(p.perturbation for p in out)
    assert set(counts) == set(PERTURBATIONS) and max(counts.values()) - min(counts.values()) <= 1


def test_plant_units_respects_kind_and_orgs_are_sanctions_only():
    out = plant_units(list(range(30)), ["ORG"] * 30, make_candidates(), CFG, "t", set())
    assert all(p.entity_id.startswith("O") for p in out)


def test_plant_units_is_deterministic():
    args = (list(range(30)), ["PERSON"] * 30, make_candidates(), CFG, "t")
    assert plant_units(*args, set()) == plant_units(*args, set())


def test_exact_keeps_name_and_others_differ_from_it():
    cands = {c["entity_id"]: c["name"] for c in make_candidates()}
    for p in plant_units(list(range(60)), ["PERSON"] * 60, make_candidates(), CFG, "t", set()):
        assert (p.name == cands[p.entity_id]) == (p.perturbation == "EXACT")


def test_raises_when_pool_is_exhausted():
    with pytest.raises(RuntimeError):
        plant_units(list(range(10)), ["ORG"] * 10, make_candidates(5, 3), CFG, "t", set())
