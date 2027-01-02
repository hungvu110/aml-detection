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
                {"num_leaves": 4, "min_data_in_leaf": 5, "learning_rate": 0.3}, {"no_clock": M.Check(drop=("hour_of_day", "day_of_week")), "one_set": M.Check(learn_from=(H,), rounds=10)},
                M.Final(dt.date(2022, 9, 2), ("hour_of_day", "day_of_week"), 40, ("R2",), 0.85, 0.7, None), ({H: 30, L: 10}, {H: 20, L: 20}, {H: 1, L: 39}))
SCHEMA = ("txn_id string, business_date date, variant string, from_account_key string, to_account_key string, "
          + ", ".join(f"{name} {'boolean' if name == 'is_cross_bank' else 'double' if name == 'amount' or '_amt_' in name or '_max_' in name else 'int'}" for name in M.STORED))
LABEL = "txn_id string, business_date date, is_sar boolean, pattern_id string, typology string"
SEEN = "account_key string, cpty_account_key string, direction string, first_date date"
RULE = R.Rule("R2", "9", {"window_days": 2, "min_amount_in": 20, "min_out_share": 0.9, "ach_only": 1}, "flow")


def test_the_file_of_the_repository_keeps_the_days_apart_and_no_account_is_a_feature():
    setup = M.load_setup()
    assert setup.train.last < setup.validation.first and setup.validation.last < setup.holdout.first and setup.train.first == dt.date(2022, 8, 29) and setup.holdout.last == dt.date(2022, 11, 5)
    assert not [name for name in M.FEATURES if "account" in name or "txn" in name or name in ("variant", "business_date", "is_sar", "pattern_id")] and len(M.FEATURES) == len(set(M.FEATURES)) == 39


@pytest.mark.parametrize("change", [{"validation": {"first_day": dt.date(2022, 9, 15), "last_day": dt.date(2022, 9, 30)}}, {"held_one_in": 1}, {"variants": []}, {"transfers_per_day": [0]},
                                    {"checks": {"x": {"drop": ["from_account_key"]}}}, {"checks": {"x": {"learn_from": ["HI-Small"]}}}, {"checks": {"x": {}}}, {"checks": {"x": {"leaves": 3}}},
                                    {"splits": [{"HI-Large": 1500}]}, {"splits": [{"HI-Large": 1500, "LI-Large": 0}]}, {"splits": [{"HI-Large": 1499, "LI-Small": 1}]}, {"splits": [{"HI-Large": 1000, "LI-Large": 501}]},
                                    {"final": {"learn_until": dt.date(2022, 10, 1), "drop": [], "transfers_per_day": 1, "beside": [], "least_cases": 1, "least_right": 1, "looked_at": None}}])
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


def test_each_data_set_gets_its_own_number_and_none_takes_from_the_other():
    one, two = SETUP.validation.first, SETUP.validation.last
    h1, h2, h3, l1, l2 = (M.Scored(v, name, True, name, False) for v, name in ((H, "h1"), (H, "h2"), (H, "h3"), (L, "l1"), (L, "l2")))
    best = {H: {one: [h1, h2, h3], two: [h3]}, L: {one: [l1, l2]}}
    assert M.divided(best, {H: 2, L: 1}) == {one: [h1, h2, l1], two: [h3]}                     # a quiet day of one data set does not make room for the other


def test_the_best_split_has_the_highest_mean_recall_among_those_right_often_enough():
    def step(right, hi, li):
        return M.Step(40, right, right, 0.0, {H: hi, L: li}, {})
    found = [({H: 30, L: 10}, step(.95, 1.0, .5)), ({H: 20, L: 20}, step(.7, .9, .8)), ({H: 10, L: 30}, step(.69, .9, 1.0))]
    assert M.best_split(found, 0.7) == found[1] and M.best_split(found, 0.96) is None


def test_a_check_learns_from_what_it_says_and_from_nothing_else(spark, made):
    rows = M.training_rows(M.with_labels(made[0], made[1], 2), SETUP, pairs_of(made[0])).toPandas()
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


def pairs_of(features):
    return M.pair_history(features, SETUP.train.first, SETUP.holdout.last)


def test_how_often_a_pair_paid_each_other_before_is_what_one_counts_by_hand(spark):
    """Against a plain count of every earlier transfer. Seven accounts in two data sets pay each other on 50 days, so that windows end, pairs pay back, and some do both on one day."""
    chance = np.random.default_rng(7)
    first, last, day0 = dt.date(2022, 9, 5), dt.date(2022, 9, 20), dt.date(2022, 8, 1)
    rows = []
    for n in range(700):
        a, b = chance.choice(7, 2, replace=False)
        rows.append((str(n), day0 + dt.timedelta(days=int(chance.integers(0, 52))), f"ibm|{(H, L)[n % 2]}|1|{a}", f"ibm|{(H, L)[n % 2]}|1|{b}"))
    frame = spark.createDataFrame(rows, "txn_id string, business_date date, from_account_key string, to_account_key string")
    counted = M.with_pair_history(frame.where(F.col("business_date").between(F.lit(first), F.lit(last))), M.pair_history(frame, first, last)).collect()
    got = {r["txn_id"]: (r["pair_out_n_before"], r["pair_back_n_before"]) for r in counted}

    def before(day, frm, to):
        return sum(f == frm and t == to and 1 <= (day - d).days <= 28 for _, d, f, t in rows)
    want = {i: (before(d, f, t), before(d, t, f)) for i, d, f, t in rows if first <= d <= last}
    assert got == want and len(counted) == len(want) > 150 and {0, 1} <= {out for out, _ in want.values()} and any(out and back for out, back in want.values())


def test_the_history_of_a_pair_knows_no_later_day(spark):
    pay = [("1", dt.date(2022, 9, 1), "x", "y"), ("2", dt.date(2022, 9, 3), "y", "x"), ("3", dt.date(2022, 9, 3), "x", "y"), ("4", dt.date(2022, 9, 9), "x", "y"), ("5", dt.date(2022, 9, 4), "x", "z")]
    schema, day = "txn_id string, business_date date, from_account_key string, to_account_key string", dt.date(2022, 9, 1)
    known = [{r["txn_id"]: (r[M.PAIR[0]], r[M.PAIR[1]]) for r in M.with_pair_history(frame, M.pair_history(frame, day, dt.date(2022, 9, 9))).collect()}
             for frame in (spark.createDataFrame(pay, schema), spark.createDataFrame([p for p in pay if p[1] <= dt.date(2022, 9, 3)], schema))]
    assert known[0] == {"1": (0, 0), "2": (0, 1), "3": (1, 0), "4": (2, 1), "5": (0, 0)}            # of the day itself nothing counts, not even what came earlier on it
    assert known[1] == {i: known[0][i] for i in ("1", "2", "3")}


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
            name, 0.0 if "_amt_" in name or "_max_" in name else 1) for name in M.STORED]))
        if case:
            labels.append((i, day, True, case, "CYCLE" if case == quiet else "FAN-OUT"))

    for v in (H, L):
        for n in range(1, 29):                     # the month before, which the history of a pair needs
            add(f"{v}e{n}", days[0] - dt.timedelta(days=n), v, "early", "bird", 3, 50)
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
    rows = M.training_rows(labelled, SETUP, pairs_of(features)).collect()
    kept_back = held(spark, [f"{v}|{n}" for v in (H, L) for n in range(20)])
    bad = {r["txn_id"] for r in rows if r["is_sar"]}
    assert 0 < len(kept_back) < 40 and len(bad) == 3 * (40 - len(kept_back))                                      # three days, and each case once a day
    assert not {r["txn_id"] for r in rows} & {r["txn_id"] for r in labelled.where("is_held").collect()}            # nor as ordinary ones
    ordinary = [r for r in rows if not r["is_sar"]]
    assert {r["weight"] for r in ordinary} == {3} and {r["weight"] for r in rows if r["is_sar"]} == {1} and 70 < len(ordinary) < 170          # about a third of 360
    assert {r["business_date"] for r in labelled.where(F.col("txn_id").isin([r["txn_id"] for r in rows])).collect()} == {dt.date(2022, 8, n) for n in (29, 30, 31)}


class Heard:
    """What the job logs. The real log goes through the JVM, where a test does not see it."""
    def __init__(self):
        self.text = ""

    def section(self, title):
        self.text += f"{title}\n"

    def info(self, message, **fields):
        self.text += f"{message}: {' '.join(f'{k}={v}' for k, v in fields.items())}\n"

    error = info


def run_job(spark, made, mode="try", setup=SETUP, log=None, **change):
    features, labels, _ = made
    asked, said, names = [], {}, J.tables()
    given = {names["ach_transfer_daily"]: features, names["txn_label"]: labels, names["account_counterparty"]: spark.createDataFrame([], SEEN), **change}
    code = J.run(spark, mode, "run-1", read=lambda name: asked.append(name) or given[name], setup=setup, rules=[RULE], said=said, log=log or Heard())
    return code, said, asked


def test_the_model_finds_the_cases_that_it_was_kept_from_and_the_rule_finds_the_quiet_one(spark, made):
    log = Heard()
    code, said, asked = run_job(spark, made, log=log)
    assert code == 0 and set(asked) == set(J.tables().values())
    few, some, many = said["R2"]
    alone = said["no rule"][-1]
    assert alone.recall[H] < many.recall[H] == 1.0 and alone.recall == alone.recall_of_model == many.recall_of_model and alone.new_alerts_per_day >= many.new_alerts_per_day
    assert said["new days"] > 0.9 and said["learnt days"] == 1.0                                                  # the quiet case is the only one it misses
    assert all(said[name][1][L] == 1.0 for name in ("model", "no_clock", "one_set"))                              # also the one that never saw LI-Large
    assert few.right == some.right == 1.0 and many.right == 1.0                                                   # 40 laundering transfers a day, and they come first
    assert many.recall == {H: 1.0, L: 1.0} and many.recall_of_model[L] == 1.0 and many.recall_of_model[H] < 1.0    # not the quiet case: only the rule points at it
    assert few.recall[H] < some.recall[H] <= many.recall[H] or few.recall[L] < some.recall[L]
    splits = {(split[H], split[L]): step for split, step in said["splits"]}
    assert list(splits) == [(30, 10), (20, 20), (1, 39)] and splits[20, 20].recall == {H: 1.0, L: 1.0} and splits[20, 20].right == 1.0                  # each has 20 a day that launder
    assert splits[30, 10].right == 0.75 and splits[30, 10].recall[L] < 1.0 and splits[1, 39].recall[H] < splits[30, 10].recall[H]
    assert said["best split"] == ({H: 20, L: 20}, splits[20, 20]) and "the best split: transfers_hi_large=20 transfers_li_large=20" in log.text
    [line] = [line for line in log.text.splitlines() if line.startswith("a split: transfers_hi_large=30")]
    assert "right_hi_large=0.667 right_li_large=1.000" in line and "rules=R2 " in line
    assert f"features={len(M.FEATURES) - 2} " in log.text                                                         # without the hour and the weekday, as `final` says
    sorted_cases = {(one.variant, one.way, one.value): (one.cases, one.found) for one in said["missed"]}
    n_held = len(held(spark, [f"{H}|{n}" for n in range(20)]))
    assert sorted_cases[H, "all", "all"] == (n_held + 1, n_held + 1) and sorted_cases[H, "kind", "CYCLE"] == (1, 1)                                     # the rule finds the quiet one
    assert sorted_cases[H, "best rank of a day", "1-1500"] == (n_held + 1, n_held + 1) and sorted_cases[H, "began", "before the judged days"][0] == n_held
    assert sorted_cases[H, "began", "in the judged days"] == (1, 1) == sorted_cases[H, "shape", "an account passes it on"] and sorted_cases[H, "shape", "one pays many"][0] == n_held
    text = log.text
    assert "with the model" in text and "day after day" in text and "ibm|" not in text and f"{H}|" not in text and "bad1" not in text                                     # the log holds totals


def test_the_sorted_cases_are_those_of_the_recall_and_their_rank_is_that_of_the_day(spark, made, monkeypatch):
    """With 10 transfers a day some cases are missed. 40 transfers of a day launder and look it: they have the ranks 1 to 40, and the quiet case comes after them."""
    monkeypatch.setattr(J.X, "RANKS", ((11, "best"), (41, "near"), (float("inf"), "far")))
    few = dataclasses.replace(SETUP, final=dataclasses.replace(SETUP.final, transfers_per_day=10), splits=(), checks={})
    _, said, _ = run_job(spark, made, setup=few)
    [step] = [step for step in said["R2"] if step.transfers_per_day == 10]
    of = {(one.variant, one.way, one.value): (one.cases, one.found) for one in said["missed"]}
    for v in (H, L):
        cases, found = of[v, "all", "all"]
        assert found < cases and found / cases == step.recall[v]
        assert sum(of.get((v, "best rank of a day", value), (0, 0))[0] for value in ("best", "near")) == len(held(spark, [f"{v}|{n}" for n in range(20)]))
        best = of.get((v, "best rank of a day", "best"), (0, 0))
        assert best[0] == best[1] and of[v, "best rank of a day", "near"][1] == 0                  # in the best ten of a day is found, and no other but for the rule
    assert sum(of.get((v, "best rank of a day", "best"), (0, 0))[0] for v in (H, L)) > 0
    assert of[H, "best rank of a day", "far"] == (1, 1) and (L, "best rank of a day", "far") not in of


def test_the_payments_of_a_pair_reach_the_transfers_that_are_scored(spark, made):
    """A case of two accounts that pay each other on 1 September, and again on the 2nd: on that day they have paid both ways."""
    features, labels, quiet = made
    case = next(name for name in sorted(held(spark, [f"{H}|w{n}" for n in range(20)])))
    row = features.where("txn_id = 'q1'").drop("txn_id", "business_date", "from_account_key", "to_account_key")
    moves = spark.createDataFrame([("w1", dt.date(2022, 9, 1), "ibm|u", "ibm|v"), ("w2", dt.date(2022, 9, 1), "ibm|v", "ibm|u"), ("w3", dt.date(2022, 9, 2), "ibm|v", "ibm|u")],
                                  "txn_id string, business_date date, from_account_key string, to_account_key string")
    bad = moves.select("txn_id", "business_date", F.lit(True).alias("is_sar"), F.lit(case).alias("pattern_id"), F.lit("CYCLE").alias("typology"))
    _, said, _ = run_job(spark, made, **{J.tables()["ach_transfer_daily"]: features.unionByName(moves.crossJoin(row)), J.tables()["txn_label"]: labels.unionByName(bad)})
    of = {(one.variant, one.way, one.value): one.cases for one in said["missed"]}
    assert of[H, "paid before", "both ways"] == 1 and of[H, "paid before", "never"] == of[H, "all", "all"] - 1 and (H, "paid before", "one way") not in of
    assert run_job(spark, made, **{J.tables()["ach_transfer_daily"]: features.where("business_date <> DATE'2022-08-05'")})[:2] == (1, {})      # a hole in the month before


def test_the_same_rows_give_the_same_model_in_any_order(spark, made):
    rows = M.training_rows(M.with_labels(made[0], made[1], 2), SETUP, pairs_of(made[0])).toPandas()
    first, second = (M.fit(frame, SETUP).model_to_string() for frame in (rows, rows.sample(frac=1, random_state=1)))
    assert first == second


def test_without_laundering_or_with_a_day_missing_there_is_no_answer(spark, made):
    features, labels, _ = made
    names = J.tables()
    assert run_job(spark, made, **{names["txn_label"]: labels.where("false")})[:2] == (1, {})
    for gone in ("business_date = DATE'2022-09-02'", "business_date = DATE'2022-08-29' AND variant = 'LI-Large'"):       # a day that is judged, and one to learn from
        assert run_job(spark, made, **{names["ach_transfer_daily"]: features.where(f"NOT ({gone})")})[:2] == (1, {})


def test_what_was_fixed_looks_at_the_holdout(spark, made):
    """The holdout is 3 and 4 September. The model learns until the 2nd. Case `late1` begins on the 3rd: nobody held it back, and the model knows nothing of it. The
    other cases that were not held back go on in the holdout, and it is not judged by them."""
    features, labels, _ = made
    late = labels.where(f"pattern_id = '{H}|1' AND business_date >= DATE'2022-09-03'").select("txn_id")
    relabelled = labels.join(late.withColumn("is_late", F.lit(True)), "txn_id", "left").withColumn("pattern_id", F.when(F.col("is_late"), f"{H}|late1").otherwise(F.col("pattern_id"))).drop("is_late")
    log = Heard()
    code, said, _ = run_job(spark, made, "confirm", log=log, **{J.tables()["txn_label"]: relabelled})
    share, step = said["last look"]
    assert code == 0 and said["passes"] is True and share == 1.0 and (step.transfers_per_day, step.right) == (40, 1.0)
    assert not held(spark, [f"{H}|1", f"{H}|late1"])
    kept_back = {v: len(held(spark, [f"{v}|{n}" for n in range(20)])) for v in (H, L)}
    assert f"cases_hi_large={kept_back[H] + 1} cases_li_large={kept_back[L]}\n" in log.text
    assert "passes=True" in log.text and "late1" not in log.text and "ibm|" not in log.text


@pytest.mark.parametrize("change, passes", [({}, True), ({"least_cases": 0.61}, False), ({"least_right": 0.76}, False), ({"beside": ()}, False)])
def test_the_answer_counts_the_cases_of_both_data_sets_with_the_rule_beside_it(change, passes):
    """Four cases of HI-Large and one of LI-Large. The model finds two, R2 a third, R3 the others: 3 of 5, and not the mean of 3/4 and 0. Three of four transfers are right."""
    one, two = SETUP.holdout.first, SETUP.holdout.last
    best = {one: [M.Scored(H, "a", True, "c1", False), M.Scored(L, "b", False, None, False)], two: [M.Scored(H, "a", True, "c2", False), M.Scored(H, "c", True, "c2", False)]}
    raised, hit = {("R2", "x", one), ("R3", "y", one)}, {("R2", H, "c3"), ("R3", H, "c4"), ("R3", L, "d1")}
    final = dataclasses.replace(SETUP.final, transfers_per_day=2, least_cases=0.6, least_right=0.75)
    final, said, log = dataclasses.replace(final, **change), {}, Heard()
    setup = M.for_the_holdout(dataclasses.replace(SETUP, final=final))
    assert J._last_look(log, final, setup, best, raised, hit, {H: {"c1", "c2", "c3", "c4"}, L: {"d1"}}, 2, said) == 0
    assert said["passes"] is passes and said["last look"][0] == (0.6 if final.beside else 0.4) and said["last look"][1].right == 0.75
    assert log.text.index("the answer") < log.text.index("rules alone: rules=R2 + R3 alerts_per_day=1 both=0.600") < log.text.index("with the model")


def test_a_rule_that_is_not_in_use_cannot_stand_beside_the_model(spark, made):
    gone = dataclasses.replace(SETUP, final=dataclasses.replace(SETUP.final, beside=("R2", "R6")))
    assert run_job(spark, made, "confirm", gone) == run_job(spark, made, "try", gone) == (1, {}, [])


def test_it_does_not_pass_when_too_few_are_right_and_it_does_not_look_twice(spark, made):
    many = dataclasses.replace(SETUP, final=dataclasses.replace(SETUP.final, transfers_per_day=120))           # 40 a day are laundering
    code, said, _ = run_job(spark, made, "confirm", many)
    assert code == 0 and said["passes"] is False and said["last look"][0] == 1.0
    looked = dataclasses.replace(SETUP, final=dataclasses.replace(SETUP.final, looked_at=dt.date(2027, 1, 2)))
    assert run_job(spark, made, "confirm", looked) == (1, {}, [])


def test_the_trial_uses_no_label_of_the_holdout(spark, made):
    """With wrong labels on those days the trial says the same."""
    features, labels, _ = made
    wrong = labels.unionByName(features.where("business_date >= DATE'2022-09-03' AND txn_id LIKE '%o%'").select("txn_id", "business_date", F.lit(True).alias("is_sar"), F.lit(f"{H}|1").alias("pattern_id"), F.lit("FAN-OUT").alias("typology")))
    said = run_job(spark, made)[1]
    assert said["missed"] and said == run_job(spark, made, **{J.tables()["txn_label"]: wrong})[1]
