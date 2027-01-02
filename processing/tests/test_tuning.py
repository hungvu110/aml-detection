"""The threshold test of IBM: the file, the choice, and the job end to end on a few transfers. HI-Large and LI-Large are short here: H and L."""
import datetime as dt
from decimal import Decimal

import pytest
import yaml

from aml_processing import rules as R, tuning as T, tuning_job as J
from aml_processing.experiment import DEV, HOLDOUT, Period

from test_rules import SEEN, TRANSACTION

REPOSITORY = T.load_plan()
H, L = "HI-Large", "LI-Large"
ACH2, ANY2 = (R.Rule("R2", v, {"window_days": 2, "min_amount_in": 100, "min_out_share": 0.9, **more}) for v, more in (("ach", {"ach_only": 1}), ("any", {})))
R3 = R.Rule("R3", "two", {"window_days": 1, "min_new_counterparties": 2, "ach_only": 1})
PERIODS = {DEV: Period(dt.date(2022, 8, 1), dt.date(2022, 8, 20)), HOLDOUT: Period(dt.date(2022, 8, 21), dt.date(2022, 8, 31))}


def plan(sets=(ACH2, ANY2, R3), in_use=(("R2", "any"),), most=1000, good_enough=0.0, one_in=1, hard=None, per_case=1, keep=False):
    return T.Plan("exp1", (H, L), PERIODS, most, hard or most, per_case, good_enough, one_in, list(sets), frozenset(in_use), keep)


def test_the_file_of_the_repository_tries_what_runs_and_keeps_the_last_weeks_apart():
    assert {name for name, _ in REPOSITORY.in_use} == {"R2", "R3", "R6"} and REPOSITORY.in_use <= {(s.rule_id, s.version) for s in REPOSITORY.sets}
    assert REPOSITORY.periods[HOLDOUT].first - REPOSITORY.periods[DEV].last == dt.timedelta(days=1) and REPOSITORY.variants == (H, L)
    assert (REPOSITORY.max_alerts_per_day, REPOSITORY.hard_alerts_per_day, REPOSITORY.alerts_per_extra_case) == (1200, 1500, 50)


@pytest.mark.parametrize("change", [
    {"holdout": {"first_day": dt.date(2022, 9, 30), "last_day": dt.date(2022, 11, 5)}}, {"grid": {"R9": {"window_days": [2]}}}, {"one_in": 0}, {"variants": []}, {"hard_alerts_per_day": 1100}, {"alerts_per_extra_case": 0},
    {"grid": {"R3": {"window_days": [1, 1], "min_new_counterparties": [3]}}}, {"grid": {"R4": {"window_days": [1], "min_amount": [5], "ach_only": [1]}}},
    {"grid": {"R4": {"window_days": [1], "min_amount": [5]}}},                 # needs the banks
])
def test_a_mistake_in_the_file_stops_the_job(tmp_path, change):
    with open(T.os.path.join(T.reference_dir(), "threshold_grid_ibm.yaml")) as handle:
        said = yaml.safe_load(handle)
    path = tmp_path / "grid.yaml"
    path.write_text(yaml.safe_dump({**said, **change}))
    with pytest.raises(R.RuleError):
        T.load_plan(str(path))


def changed(tmp_path, **change):
    with open(T.os.path.join(T.reference_dir(), "threshold_grid_ibm.yaml")) as handle:
        said = yaml.safe_load(handle)
    path = tmp_path / "grid.yaml"
    path.write_text(yaml.safe_dump({**said, **change}))
    return str(path)


def test_a_rule_can_have_several_grids(tmp_path):
    one = {"window_days": [28], "min_new_counterparties": [3], "min_amount": [1000]}
    found = T.load_plan(changed(tmp_path, agreed={}, grid={"R6": [one, {**one, "window_days": [7, 14]}]}))
    sets = [s for s in found.sets if s.rule_id == "R6" and (s.rule_id, s.version) not in found.in_use]
    assert sorted(s.params["window_days"] for s in sets) == [7, 14, 28]


def test_the_repository_keeps_what_runs_and_chooses_other_rules_beside_it(tmp_path):
    assert REPOSITORY.keep_in_use and {s.rule_id for s in REPOSITORY.sets if (s.rule_id, s.version) not in REPOSITORY.in_use} == {"R7"}
    with pytest.raises(R.RuleError, match="true or false"):
        T.load_plan(changed(tmp_path, keep_in_use="yes"))


def test_what_a_person_agreed_to_is_suggested_and_nothing_else(tmp_path):
    """The owner chose from the price list: R2 as it runs, R6 and R7, and R3 no more."""
    assert {rule_id for rule_id, _ in REPOSITORY.agreed} == {"R2", "R6", "R7"} and REPOSITORY.agreed - REPOSITORY.in_use == {(s.rule_id, s.version) for s in REPOSITORY.sets if s.rule_id == "R7"}
    assert T.chosen(REPOSITORY, {}, {H: 1, L: 1}) == REPOSITORY.agreed
    with pytest.raises(R.RuleError, match="not tried"):
        T.load_plan(changed(tmp_path, agreed={"R6": {"window_days": 7, "min_new_counterparties": 3, "min_amount": 5000}}))


def test_the_price_list_has_the_cheapest_way_to_each_share_and_no_limit():
    """Of 4 cases in each data set: `sharp` finds 2 for 100 alerts a day, R3 another one for 50, and `wide` 3 for 900. Two data sets, so each costs twice as much."""
    wide, sharp, three = R.Rule("R2", "wide", {}), R.Rule("R2", "sharp", {}), R.Rule("R3", "x", {})
    each = {("R2", "wide"): T.Found(18000, 1800, frozenset(), frozenset("abc")), ("R2", "sharp"): T.Found(2000, 1000, frozenset(), frozenset("ab")), ("R3", "x"): T.Found(1000, 1000, frozenset(), frozenset("d"))}
    scores = {(name, v): f for name, f in each.items() for v in (H, L)}
    prices = T.price_list(plan([wide, sharp, three], [("R2", "sharp")], 10, keep=True), scores, {H: 4, L: 4})
    assert [(p.recall, p.per_day, p.names) for p in prices] == [(0.25, 100, (("R3", "x"),)), (0.5, 200, (("R2", "sharp"),)), (0.75, 300, (("R2", "sharp"), ("R3", "x"))), (1.0, 1900, (("R2", "wide"), ("R3", "x")))]
    assert prices[2].precision == pytest.approx(2 / 3) and prices[2].by_variant == {H: 0.75, L: 0.75}
    assert len(T.price_list(plan([wide, sharp, three], ()), scores, {H: 4, L: 4}, step=0.3)) == 2


def test_what_runs_stays_when_it_is_kept():
    """R2 in use catches little. Alone the better set would take its place; kept, R3 is put beside it, and it takes its part of the limit."""
    two, three = [R.Rule("R2", v, {}) for v in ("now", "better")], R.Rule("R3", "x", {})
    scores = {(name, v): f for v in (H, L) for name, f in ((("R2", "now"), found(100, "a")), (("R2", "better"), found(100, "a", "b", "c")), (("R3", "x"), found(50, "d")))}
    def best(keep, most):
        return T.chosen(plan([*two, three], [("R2", "now")], most, keep=keep), scores, {H: 4, L: 4})
    assert best(False, 400) == {("R2", "better"), ("R3", "x")} and best(True, 400) == {("R2", "now"), ("R3", "x")} and best(True, 250) == {("R2", "now")}
    with pytest.raises(R.RuleError, match="no room"):
        best(True, 150)


def test_the_limit_looks_at_the_last_days_too():
    """Ten alerts a day on the mean of 61 days, and twenty a day on the last thirty."""
    period = Period(dt.date(2022, 8, 1), dt.date(2022, 9, 30))
    assert T.per_day(T.Found(610, n_late=600), period) == 20 and T.per_day(T.Found(610, n_late=30), period) == 10
    two = [R.Rule("R2", v, {}) for v in ("rising", "flat")]
    scores = {(("R2", v), variant): T.Found(200, 0, frozenset(), frozenset(c), late) for v, c, late in (("rising", "abc", 300), ("flat", "ab", 100)) for variant in (H, L)}
    assert T.chosen(plan(two, (), 20), scores, {H: 4, L: 4}) == {("R2", "flat")} and T.chosen(plan(two, (), 30), scores, {H: 4, L: 4}) == {("R2", "rising")}


def found(per_day, *cases):
    return T.Found(per_day * 20, 0, frozenset(), frozenset(cases))


def choose(most, good_enough=0.0, low=None, **more):
    """R2 wide catches the most and costs the most; R3 catches one case that no R2 does. `low`: what each finds in the other data set."""
    wide, sharp = (R.Rule("R2", v, {}) for v in ("wide", "sharp"))
    three = R.Rule("R3", "x", {})
    high = {("R2", "wide"): found(900, "a", "b", "c"), ("R2", "sharp"): found(100, "a", "b"), ("R3", "x"): found(50, "d")}
    scores = {(name, v): (high if v == H else low or {}).get(name, found(0)) for name in high for v in (H, L)}
    return T.chosen(plan([wide, sharp, three], (), most, good_enough, **more), scores, {H: 4, L: 4})


def test_the_rules_are_chosen_together_for_the_most_cases_under_the_limit():
    assert choose(1000) == {("R2", "wide"), ("R3", "x")}                # all four cases
    assert choose(949) == {("R2", "sharp"), ("R3", "x")}                # three, and not the three of `wide` alone, which cost more
    assert choose(100) == {("R2", "sharp")} and choose(60) == {("R3", "x")} and choose(10) == frozenset()


def test_the_limit_is_a_ceiling_and_not_an_aim():
    assert choose(1000, good_enough=0.15) == {("R2", "sharp"), ("R3", "x")}        # one case of eight less, for 800 alerts a day less


def test_more_alerts_are_allowed_when_each_extra_case_is_cheap_enough():
    """Under 200 a day: `sharp` and R3, three cases for 150 alerts. `wide` and R3 find one case more, for 800 a day over 20 days: 16 000 alerts."""
    small, large = {("R2", "sharp"), ("R3", "x")}, {("R2", "wide"), ("R3", "x")}
    assert choose(200, hard=1000, per_case=15999) == small and choose(200, hard=1000, per_case=16000) == large
    assert choose(200, hard=949, per_case=10**6) == small               # the second limit holds, however many it finds


def test_each_data_set_counts_as_much_as_the_other():
    low = {("R2", "sharp"): found(0, "e", "f", "g", "h")}
    assert choose(949, low=low) == {("R2", "sharp"), ("R3", "x")} and choose(1000, low=low) == {("R2", "sharp"), ("R3", "x")}


# id: (day, from, to, amount, payment type, its case; "-" is laundering without a case)
MOVES = {
    "h1": (3, "H|a", "H|m", 200, "ACH", "H|1"), "h2": (4, "H|m", "H|b", 190, "ACH", "H|1"),                     # passed on by ACH: laundering
    "h3": (3, "H|p", "H|m", 900, "CHEQUE", None),                                                              # which a cheque hides from the rule that looks at every type
    "h4": (5, "H|c", "H|n", 300, "CHEQUE", None), "h5": (6, "H|n", "H|d", 300, "CHEQUE", None),                 # passed on by cheque: ordinary
    "h6": (7, "H|e", "H|f", 10, "ACH", "-"), "h7": (7, "H|e", "H|g", 10, "ACH", None),                          # two new receivers
    "l1": (8, "L|a", "L|m", 200, "ACH", "L|1"), "l2": (8, "L|m", "L|b", 200, "ACH", "L|1"),
    "x1": (25, "H|a", "H|m", 200, "ACH", "H|2"), "x2": (26, "H|m", "H|b", 200, "ACH", "H|2"), "x3": (25, "L|a", "L|m", 200, "ACH", "L|2"), "x4": (25, "L|m", "L|b", 200, "ACH", "L|2"),
}
LONG = {"H": H, "L": L}


def account(short):
    variant, name = short.split("|")
    return f"ibm|{LONG[variant]}|1|{name}"


def run_job(spark, mode="try", before=(), the_plan=None, moves=MOVES):
    def at(n):
        return dt.date(2022, 8, n)

    def case(short):
        return None if short in (None, "-") else f"{LONG[short[0]]}|{short[2:]}"

    tx = [(i, at(n), dt.datetime(2022, 8, n, 8 + k % 12), LONG[a[0]], account(a), account(b), "1", "1", Decimal(amount), kind) for k, (i, (n, a, b, amount, kind, _)) in enumerate(moves.items())]
    pairs = {}
    for _, (n, a, b, *_) in moves.items():
        for own, other, way in ((a, b, "OUT"), (b, a, "IN")):
            key = (account(own), account(other), way)
            pairs[key] = min(n, pairs.get(key, 99))
    given = {
        "transaction": spark.createDataFrame(tx, TRANSACTION),
        "account_counterparty": spark.createDataFrame([(*key, at(n)) for key, n in pairs.items()], SEEN),
        "txn_label": spark.createDataFrame([(i, at(n), c is not None, case(c)) for i, (n, *_, c) in moves.items()], "txn_id string, business_date date, is_sar boolean, pattern_id string"),
        "threshold_experiment": spark.createDataFrame(list(before), "experiment_id string, split string, rule_id string, param_set_id string, is_in_use boolean, is_suggested boolean"),
    }
    names, written, recorded = J.tables(), {}, []
    given = {names[name]: frame for name, frame in given.items()}
    code = J.run(spark, mode, "run-1", read=given.__getitem__, write=lambda df, table, _: written.__setitem__(table, df.collect()), record=recorded.append, plan=the_plan or plan())
    [rows] = written.values() if written else [()]
    return code, {(r["variant"], r["rule_id"], r["param_set_id"]): r for r in rows}, recorded


@pytest.fixture(scope="module")
def tried(spark):
    return run_job(spark)


def test_every_set_is_measured_for_each_data_set_before_the_holdout(tried):
    code, rows, recorded = tried
    assert code == 0 and len(rows) == 2 * (3 + 2) and all(row[-2] is True for one in recorded for row in one)
    assert {(r["split"], r["eval_end"]) for r in rows.values()} == {(DEV, PERIODS[DEV].last)}
    counts = {name: (r["n_alerts"], r["tp"], r["n_sar_txns_found"], r["n_sar_txns"], r["n_cases_found"], r["n_cases"]) for name, r in rows.items()}
    assert counts == {
        (H, "R2", "ach"): (1, 1, 2, 3, 1, 1), (H, "R2", "any"): (1, 0, 0, 3, 0, 1), (H, "R3", "two"): (1, 1, 1, 3, 0, 1), (H, T.ALL, T.IN_USE): (1, 0, 0, 3, 0, 1), (H, T.ALL, T.SUGGESTED): (1, 1, 2, 3, 1, 1),
        (L, "R2", "ach"): (1, 1, 2, 2, 1, 1), (L, "R2", "any"): (1, 1, 2, 2, 1, 1), (L, "R3", "two"): (0, 0, 0, 2, 0, 1), (L, T.ALL, T.IN_USE): (1, 1, 2, 2, 1, 1), (L, T.ALL, T.SUGGESTED): (1, 1, 2, 2, 1, 1)}
    assert {name[1:] for name, r in rows.items() if r["is_suggested"]} == {("R2", "ach"), (T.ALL, T.SUGGESTED)}


def test_no_id_of_an_account_a_transaction_or_a_case_is_written(tried):
    text = " ".join(str(value) for r in tried[1].values() for value in r)
    assert "ibm|" not in text and not any(i in text.split() for i in MOVES) and f"{H}|" not in text


def test_accounts_that_do_not_launder_are_sampled_and_stand_for_the_rest(spark):
    """Two hundred ordinary accounts pass money on. One in four is tried, and counts four times; the laundering one counts once."""
    moves = {"h1": MOVES["h1"], "h2": MOVES["h2"], "l1": MOVES["l1"], "l2": MOVES["l2"]}
    for n in range(200):
        moves |= {f"i{n}": (5, f"H|s{n}", f"H|w{n}", 500, "ACH", None), f"o{n}": (6, f"H|w{n}", f"H|t{n}", 500, "ACH", None)}
    code, rows, _ = run_job(spark, the_plan=plan([ACH2], [("R2", "ach")], one_in=4), moves=moves)
    r = rows[H, "R2", "ach"]
    assert code == 0 and r["tp"] == 1 and (r["n_alerts"] - 1) % 4 == 0 and 120 < r["n_alerts"] < 280


def test_what_an_account_sends_to_itself_counts_as_laundering_that_no_rule_finds(spark):
    code, rows, _ = run_job(spark, moves={**MOVES, "h8": (9, "H|k", "H|k", 50, "ACH", "H|9")})
    r = rows[H, "R2", "ach"]
    assert code == 0 and (r["n_sar_txns_found"], r["n_sar_txns"], r["n_cases_found"], r["n_cases"]) == (2, 4, 1, 2)


def test_who_launders_only_in_the_holdout_is_an_ordinary_account_before_it(spark):
    """`z` passes money on in both periods. With next to nobody sampled, it is tried only if the labels of the holdout were read."""
    moves = {**MOVES, "z1": (10, "H|y", "H|z", 400, "ACH", None), "z2": (11, "H|z", "H|w", 400, "ACH", None), "z3": (25, "H|z", "H|w", 400, "ACH", "H|2")}
    code, rows, _ = run_job(spark, the_plan=plan(one_in=10**9), moves=moves)
    assert code == 0 and rows[H, "R2", "ach"]["n_alerts"] == 1


def before(tried):
    return [(r["experiment_id"], r["split"], r["rule_id"], r["param_set_id"], r["is_in_use"], r["is_suggested"]) for r in tried[1].values()]


def test_the_holdout_is_measured_once_for_what_was_suggested(spark, tried):
    code, rows, _ = run_job(spark, "confirm", before(tried))
    assert code == 0 and {name[1:] for name in rows} == {("R2", "ach"), ("R2", "any"), (T.ALL, T.IN_USE), (T.ALL, T.SUGGESTED)}
    assert {(r["split"], r["n_cases"]) for r in rows.values()} == {(HOLDOUT, 1)} and rows[H, T.ALL, T.SUGGESTED]["n_cases_found"] == 1
    assert run_job(spark, "confirm", [*before(tried), ("another", HOLDOUT, "R2", "any", True, False)]) == (1, {}, [])
    assert run_job(spark, "try", [*before(tried), ("exp1", HOLDOUT, "R2", "any", True, False)]) == (1, {}, [])


def test_a_rule_may_look_at_the_holdout_once_beside_what_is_kept(spark):
    """R2 was there before, and stays as it is. R3 was suggested beside it and was never there, so it may look; the next time it may not."""
    kept = plan(keep=True)
    tried_before = [("exp1", DEV, "R2", "any", True, True), ("exp1", DEV, "R3", "two", False, True), ("older", HOLDOUT, "R2", "any", False, True), ("older", HOLDOUT, T.ALL, T.IN_USE, True, False)]
    code, rows, _ = run_job(spark, "confirm", tried_before, kept)
    assert code == 0 and {name[1:] for name in rows} == {("R2", "any"), ("R3", "two"), (T.ALL, T.IN_USE), (T.ALL, T.SUGGESTED)}
    assert run_job(spark, "confirm", [*tried_before, ("older", HOLDOUT, "R3", "one", False, True)], kept) == (1, {}, [])
    assert run_job(spark, "confirm", tried_before) == (1, {}, [])                                  # the rules in use were free to change
    assert run_job(spark, "confirm", tried_before[:1], kept) == (1, {}, [])                        # nothing new was suggested


def test_there_is_nothing_to_confirm_before_the_sets_were_tried_or_when_another_version_runs(spark, tried):
    assert run_job(spark, "confirm") == (1, {}, [])
    assert run_job(spark, "confirm", before(tried), plan(in_use=[("R3", "two")])) == (1, {}, [])


def test_a_period_without_laundering_says_nothing(spark):
    assert run_job(spark, moves={k: v for k, v in MOVES.items() if not k.startswith("l")}) == (1, {}, [])


def test_the_alerts_of_the_last_days_are_counted_apart(spark):
    period, one = Period(dt.date(2022, 8, 1), dt.date(2022, 9, 30)), account("H|a")
    alerts = spark.createDataFrame([("a1", one, dt.date(2022, 8, 31), ["t1", "t2"]), ("a2", one, dt.date(2022, 9, 1), ["t2"]), ("a3", one, dt.date(2022, 9, 30), ["t3"])],
                                   "alert_id string, account_key string, business_date date, txn_ids array<string>")
    bad = spark.createDataFrame([("t2", dt.date(2022, 8, 30), f"{H}|1")], "txn_id string, business_date date, pattern_id string")
    found = T.score(alerts, bad, spark.createDataFrame([(one,)], "account_key string"), plan(), period)
    assert found[H] == T.Found(3, 2, frozenset({"t2"}), frozenset({f"{H}|1"}), 2) and found[L] == T.Found()
