"""The model of the ACH transfers: the file, what it learns from, and the trial end to end on made-up transfers, where laundering is large and between strangers.
Needs Java 17, as in the image and in CI: the Arrow of Spark 3.5 does not work on Java 21."""
import dataclasses
import datetime as dt

import numpy as np
import pytest
import yaml
from pyspark.sql import functions as F

from aml_processing import rules as R, transfer_model as M, transfer_model_job as J
from aml_processing.experiment import Period

H, L = "HI-Large", "LI-Large"
SETUP = M.Setup((H, L), Period(dt.date(2022, 8, 29), dt.date(2022, 8, 31)), Period(dt.date(2022, 9, 1), dt.date(2022, 9, 2)), Period(dt.date(2022, 9, 3), dt.date(2022, 9, 4)), 2, 3, (2, 10, 40), 30,
                {"num_leaves": 4, "min_data_in_leaf": 5, "learning_rate": 0.3}, {"no_clock": M.Check(drop=("hour_of_day", "day_of_week")), "one_set": M.Check(learn_from=(H,), rounds=10)})
SCHEMA = ("txn_id string, business_date date, variant string, from_account_key string, to_account_key string, "
          + ", ".join(f"{name} {'boolean' if name == 'is_cross_bank' else 'double' if name == 'amount' or '_amt_' in name or '_max_' in name else 'int'}" for name in M.FEATURES))
LABEL = "txn_id string, business_date date, is_sar boolean, pattern_id string"
SEEN = "account_key string, cpty_account_key string, direction string, first_date date"
RULE = R.Rule("R2", "9", {"window_days": 2, "min_amount_in": 20, "min_out_share": 0.9, "ach_only": 1}, "flow")


def test_the_file_of_the_repository_keeps_the_days_apart_and_no_account_is_a_feature():
    setup = M.load_setup()
    assert setup.train.last < setup.validation.first and setup.validation.last < setup.holdout.first and setup.train.first == dt.date(2022, 8, 29) and setup.holdout.last == dt.date(2022, 11, 5)
    assert not [name for name in M.FEATURES if "account" in name or "txn" in name or name in ("variant", "business_date", "is_sar", "pattern_id")] and len(M.FEATURES) == len(set(M.FEATURES)) == 37


@pytest.mark.parametrize("change", [{"validation": {"first_day": dt.date(2022, 9, 15), "last_day": dt.date(2022, 9, 30)}}, {"held_one_in": 1}, {"variants": []}, {"transfers_per_day": [0]},
                                    {"checks": {"x": {"drop": ["from_account_key"]}}}, {"checks": {"x": {"learn_from": ["HI-Small"]}}}, {"checks": {"x": {}}}, {"checks": {"x": {"leaves": 3}}}])
def test_a_mistake_in_the_file_stops_the_job(tmp_path, change):
    with open(M.os.path.join(M.reference_dir(), "transfer_model.yaml")) as handle:
        said = yaml.safe_load(handle)
    path = tmp_path / "model.yaml"
    path.write_text(yaml.safe_dump({**said, **change}))
    with pytest.raises(M.ModelError):
        M.load_setup(str(path))


def test_the_average_precision():
    assert M.average_precision(np.array([True, True, False]), np.array([.9, .8, .1])) == 1.0
    assert M.average_precision(np.array([False, True, False, True]), np.array([.9, .8, .7, .6])) == pytest.approx((1 / 2 + 2 / 4) / 2)
    # the ordinary one stands for three: it comes first, and then one of four is laundering
    assert M.average_precision(np.array([False, True]), np.array([.9, .8]), np.array([3, 1])) == pytest.approx(1 / 4)


def test_the_cases_that_the_best_transfers_point_at():
    day, other = SETUP.validation.first, SETUP.validation.last
    scored = {day: [M.Scored(H, "a", True, "c1", False), M.Scored(H, "a", True, "c2", True)], other: [M.Scored(L, "b", False, None, False), M.Scored(L, "b", True, "c1", False)]}
    assert M.found_cases(scored, 1, {H: {"c1", "c2"}, L: {"c1"}}) == {H: 0.5, L: 0.0} and M.found_cases(scored, 2, {H: {"c1", "c2"}, L: {"c1"}}) == {H: 1.0, L: 1.0}


def test_a_check_learns_from_what_it_says_and_from_nothing_else(spark, made):
    rows = M.training_rows(M.with_labels(made[0], made[1], 2), SETUP).toPandas()
    clock, one_set = (M.fit(rows, SETUP, SETUP.checks[name]) for name in ("no_clock", "one_set"))
    assert clock.num_feature() == len(M.FEATURES) - 2 and not {"hour_of_day", "day_of_week"} & set(clock.feature_name()) and one_set.num_trees() == 10
    assert one_set.model_to_string() == M.fit(rows[rows["variant"] == H], SETUP, M.Check(rounds=10)).model_to_string()


def test_what_the_best_transfers_add_to_the_rules():
    """Two days. The rules raised `a` on the first and point at case c1. On the first day the model puts `a` and an ordinary one of `c` first, on the second `b` twice."""
    one, two = SETUP.validation.first, SETUP.validation.last
    scored = {one: [M.Scored(H, "a", True, "c1", False), M.Scored(L, "c", False, None, False)], two: [M.Scored(H, "b", True, "c2", True), M.Scored(H, "b", True, None, False), M.Scored(H, "b", True, "c3", False)]}
    small, large = M.steps(scored, {("a", one)}, {H: {"c1"}, L: set()}, {H: {"c1", "c2", "c3", "c4"}, L: {"d1"}}, dataclasses.replace(SETUP, transfers_per_day=(1, 2)))
    assert (small.right, small.right_unseen, small.new_alerts_per_day, small.recall, small.recall_of_model) == (1.0, 1.0, 0.5, {H: 0.5, L: 0.0}, {H: 0.5, L: 0.0})
    assert (large.right, large.right_unseen, large.new_alerts_per_day) == (0.75, 2 / 3, 1.0)                 # `b` on one day is one alert, whatever it sent
    assert large.recall[H] == 0.5                       # c3 is third on its day: a quiet first day does not make room for it


def test_equal_scores_have_one_order():
    assert M.best_first(np.array([.5, .9, .5]), np.array(["b", "c", "a"])).tolist() == [1, 2, 0]


def held(spark, names):
    frame = spark.createDataFrame([(n,) for n in names], "pattern_id string").where(F.pmod(F.xxhash64("pattern_id"), F.lit(SETUP.held_one_in)) == 0)
    return {r[0] for r in frame.collect()}


@pytest.fixture(scope="module")
def made(spark):
    """Features and labels. 20 cases in each data set, a transfer of each on every day; and a case that only a rule can see, because its transfers look ordinary."""
    rows, labels, days = [], [], [dt.date(2022, 8, 29) + dt.timedelta(days=n) for n in range(7)]
    quiet = next(iter(sorted(held(spark, [f"{H}|q{n}" for n in range(20)]))))

    def add(i, day, variant, frm, to, amount, known, case=None):
        rows.append((i, day, variant, f"ibm|{variant}|1|{frm}", f"ibm|{variant}|1|{to}", *[{"amount": float(amount), "pair_known_days": known, "is_cross_bank": False, "hour_of_day": 9}.get(
            name, 0.0 if "_amt_" in name or "_max_" in name else 1) for name in M.FEATURES]))
        if case:
            labels.append((i, day, True, case))

    for v in (H, L):
        for d, day in enumerate(days):
            for n in range(60):
                add(f"{v}o{d}-{n}", day, v, f"s{n}", f"t{n}", 1 + n % 10, 50)
            for n in range(20):
                add(f"{v}b{d}-{n}", day, v, f"bad{n}", f"gone{n}-{d}", 9000 + n, 0, f"{v}|{n}")
    add("q1", days[3], H, "p", "mule", 30, 50, quiet)
    add("q2", days[4], H, "mule", "boss", 30, 50, quiet)
    return spark.createDataFrame(rows, SCHEMA).persist(), spark.createDataFrame(labels, LABEL).persist(), quiet


def test_the_held_cases_are_not_learnt_from_in_any_way(spark, made):
    features, labels, _ = made
    labelled = M.with_labels(features, labels, SETUP.held_one_in)
    rows = M.training_rows(labelled, SETUP).collect()
    kept_back = held(spark, [f"{v}|{n}" for v in (H, L) for n in range(20)])
    bad = {r["txn_id"] for r in rows if r["is_sar"]}
    assert 0 < len(kept_back) < 40 and len(bad) == 3 * (40 - len(kept_back))                                      # three days, and each case once a day
    assert not {r["txn_id"] for r in rows} & {r["txn_id"] for r in labelled.where("is_held").collect()}            # nor as ordinary ones
    ordinary = [r for r in rows if not r["is_sar"]]
    assert {r["weight"] for r in ordinary} == {3} and {r["weight"] for r in rows if r["is_sar"]} == {1} and 70 < len(ordinary) < 170          # about a third of 360
    assert {r["business_date"] for r in labelled.where(F.col("txn_id").isin([r["txn_id"] for r in rows])).collect()} == {dt.date(2022, 8, n) for n in (29, 30, 31)}


def run_job(spark, made, **change):
    features, labels, _ = made
    asked, said, names = [], {}, J.tables()
    given = {names["ach_transfer_daily"]: features, names["txn_label"]: labels, names["account_counterparty"]: spark.createDataFrame([], SEEN), **change}
    code = J.run(spark, "run-1", read=lambda name: asked.append(name) or given[name], setup=SETUP, rules=[RULE], said=said)
    return code, said, asked


def test_the_model_finds_the_cases_that_it_was_kept_from_and_the_rule_finds_the_quiet_one(spark, made, capfd):
    code, said, asked = run_job(spark, made)
    assert code == 0 and set(asked) == set(J.tables().values())
    few, some, many = said["R2"]
    alone = said["no rule"][-1]
    assert alone.recall[H] < many.recall[H] == 1.0 and alone.recall == alone.recall_of_model == many.recall_of_model and alone.new_alerts_per_day >= many.new_alerts_per_day
    assert said["new days"] > 0.9 and said["learnt days"] == 1.0                                                  # the quiet case is the only one it misses
    assert all(said[name][1][L] == 1.0 for name in ("model", "no_clock", "one_set"))                              # also the one that never saw LI-Large
    assert few.right == some.right == 1.0 and many.right == 1.0                                                   # 40 laundering transfers a day, and they come first
    assert many.recall == {H: 1.0, L: 1.0} and many.recall_of_model[L] == 1.0 and many.recall_of_model[H] < 1.0    # not the quiet case: only the rule points at it
    assert few.recall[H] < some.recall[H] <= many.recall[H] or few.recall[L] < some.recall[L]
    text = "".join(capfd.readouterr())
    assert "ibm|" not in text and f"{H}|" not in text and "bad1" not in text                                     # the log holds totals


def test_the_same_rows_give_the_same_model_in_any_order(spark, made):
    rows = M.training_rows(M.with_labels(made[0], made[1], 2), SETUP).toPandas()
    first, second = (M.fit(frame, SETUP).model_to_string() for frame in (rows, rows.sample(frac=1, random_state=1)))
    assert first == second


def test_without_laundering_or_with_a_day_missing_there_is_no_answer(spark, made):
    features, labels, _ = made
    names = J.tables()
    assert run_job(spark, made, **{names["txn_label"]: labels.where("false")})[:2] == (1, {})
    for gone in ("business_date = DATE'2022-09-02'", "business_date = DATE'2022-08-29' AND variant = 'LI-Large'"):       # a day that is judged, and one to learn from
        assert run_job(spark, made, **{names["ach_transfer_daily"]: features.where(f"NOT ({gone})")})[:2] == (1, {})
