from aml_datagen.config import load_config
from aml_datagen.naming.generate import MAX_REGEN, NameIndex, generate_names
from aml_common.names import normalize_name

CFG = load_config("datagen/configs/datagen.yaml")


def test_name_index_flags_a_near_match_and_ignores_unrelated():
    idx = NameIndex([normalize_name("Ivan Petrov")])
    assert idx.best_score(normalize_name("Ivan Petrow"), 0.85) >= 0.85
    assert idx.best_score(normalize_name("Zed Quux"), 0.85) == 0.0


def test_generate_names_is_deterministic():
    accounts = [("s0", i, f"C_{i}") for i in range(30)]
    a = generate_names(CFG, accounts, NameIndex([])).to_pylist()
    b = generate_names(CFG, accounts, NameIndex([])).to_pylist()
    assert a == b and len({r["customer_name"] for r in a}) > 20


def test_same_customer_shares_one_name():
    rows = generate_names(CFG, [("s0", 1, "C_1"), ("s0", 2, "C_1")], NameIndex([])).to_pylist()
    assert rows[0]["customer_name"] == rows[1]["customer_name"]


def test_names_avoid_every_word_of_s0_and_stay_below_threshold():
    idx = NameIndex([normalize_name("Ivan Petrov"), normalize_name("Anna Kowalski")])
    rows = generate_names(CFG, [("s0", i, None) for i in range(20)], idx).to_pylist()
    for r in rows:
        assert not idx.has_known_word(normalize_name(r["customer_name"]))
        assert idx.best_score(normalize_name(r["customer_name"]), 0.85) == 0.0


def test_regenerates_when_the_filter_rejects_a_name():
    class RejectFirst(NameIndex):
        calls = 0

        def best_score(self, norm, cutoff):  # noqa: ARG002
            RejectFirst.calls += 1
            return 0.9 if RejectFirst.calls == 1 else 0.0
    row = generate_names(CFG, [("s0", 1, None)], RejectFirst([]), rare_only=False).to_pylist()[0]
    assert row["regen_count"] == 1


def test_workers_give_the_same_names_as_one_process():
    accounts = [("s0", i, f"C_{i}") for i in range(40)]
    a = generate_names(CFG, accounts, NameIndex([]), workers=1).to_pylist()
    b = generate_names(CFG, accounts, NameIndex([]), workers=4).to_pylist()
    assert a == b


def test_raises_when_every_attempt_collides():
    class Always(NameIndex):
        def best_score(self, norm, cutoff):  # noqa: ARG002
            return 1.0
    import pytest
    with pytest.raises(RuntimeError, match=str(MAX_REGEN)):
        generate_names(CFG, [("s0", 1, None)], Always([]), rare_only=False)
