"""The threshold test end to end, on a grid of a few sets: the tables are DataFrames handed to `read`, what it writes is collected."""
import datetime as dt

import pytest

from aml_processing import experiment as E, experiment_job as J
from aml_processing.rules import Rule

from test_graph import frames

DEV, HOLDOUT = E.Period(dt.date(2025, 1, 1), dt.date(2025, 1, 20)), E.Period(dt.date(2025, 1, 21), dt.date(2025, 1, 31))
SETS = [Rule("R2", "in=100", {"window_days": 2, "min_amount_in": 100, "min_out_share": 0.9}), Rule("R2", "in=1000", {"window_days": 2, "min_amount_in": 1000, "min_out_share": 0.9}),
        Rule("R2", "in=5000", {"window_days": 2, "min_amount_in": 5000, "min_out_share": 0.9}),                          # neither in use nor any good
        Rule("CYCLE", "14", {"window_days": 14, "max_accounts": 5}), Rule("CYCLE", "14 falling", {"window_days": 14, "max_accounts": 5, "min_returned_share": 0.5})]
GRID = E.Grid("exp1", "AMLGENTEX", {E.DEV: DEV, E.HOLDOUT: HOLDOUT}, SETS, frozenset({("R2", "in=100"), ("CYCLE", "14")}))
# id: (day, from, to, amount, its case)
MOVES = {"p1": (3, "a", "m", 2000, "c1"), "p2": (4, "m", "b", 1900, "c1"),                                              # passed on, laundering
         "q1": (5, "a", "n", 200, None), "q2": (6, "n", "b", 190, None),                                                # passed on, ordinary
         "r1": (7, "x", "y", 500, "c2"), "r2": (8, "y", "z", 400, "c2"), "r3": (9, "z", "x", 300, "c2"),                # a cycle, laundering
         "o1": (10, "u", "v", 10, None), "o2": (11, "v", "w", 10, None), "o3": (12, "w", "u", 50, None),                # a cycle, ordinary: more comes back
         "h1": (22, "a", "m", 2000, "c3"), "h2": (23, "m", "b", 1900, "c3"), "h3": (24, "k", "l", 5, None)}


def run_job(spark, mode, before=(), labels=None):
    names = J.tables("amlgentex")
    transaction, edges = frames(spark, [(i, day, src, dst, amount) for i, (day, src, dst, amount, _) in MOVES.items()])
    labelled = [(i, dt.date(2025, 1, day), case is not None, case) for i, (day, *_, case) in MOVES.items() if labels is None or i in labels]
    cases = {case: min(day for day, *_, c in MOVES.values() if c == case) for case in ("c1", "c2", "c3")}
    given = {
        "transaction": transaction, "account_edge_daily": edges,
        "account_counterparty": spark.createDataFrame([], "account_key string, cpty_account_key string, direction string, first_date date"),
        "txn_label": spark.createDataFrame(labelled, "txn_id string, business_date date, is_sar boolean, pattern_id string"),
        "laundering_pattern": spark.createDataFrame([(c, "a", dt.date(2025, 1, day)) for c, day in cases.items()], "pattern_id string, account_key string, first_date date"),
        "threshold_experiment": spark.createDataFrame(list(before), "experiment_id string, split string, rule_id string, param_set_id string, is_in_use boolean, is_suggested boolean"),
    }
    given = {names[name]: frame for name, frame in given.items()}
    written, recorded = {}, []
    code = J.run(spark, mode, "amlgentex", "run-1", read=given.__getitem__, write=lambda df, table, _: written.__setitem__(table, df.collect()), record=recorded.append, grid=GRID)
    [rows] = written.values() if written else [None]
    return code, {(r["rule_id"], r["param_set_id"]): r for r in rows or ()}, recorded


@pytest.fixture(scope="module")
def tried(spark):
    return run_job(spark, "try")


def test_every_set_is_measured_on_the_days_before_the_holdout(tried):
    code, rows, recorded = tried
    assert code == 0 and list(rows) == [(s.rule_id, s.version) for s in SETS] and all(row[-2] is True for one in recorded for row in one)
    assert {(r["split"], r["eval_start"], r["eval_end"], r["n_cases"], r["n_sar_txns"]) for r in rows.values()} == {(E.DEV, DEV.first, DEV.last, 2, 5)}      # c3 is of the holdout
    counts = {name: (r["n_alerts"], r["tp"], r["n_cases_found"], r["n_cases_only_it"]) for name, r in rows.items()}
    assert counts == {("R2", "in=100"): (2, 1, 1, 1), ("R2", "in=1000"): (1, 1, 1, 1), ("R2", "in=5000"): (0, 0, 0, 0), ("CYCLE", "14"): (2, 1, 1, 1), ("CYCLE", "14 falling"): (1, 1, 1, 1)}


def test_the_better_set_is_suggested_and_the_one_in_use_is_marked(tried):
    _, rows, _ = tried
    assert {name for name, r in rows.items() if r["is_suggested"]} == {("R2", "in=1000"), ("CYCLE", "14 falling")}
    assert {name for name, r in rows.items() if r["is_in_use"]} == GRID.in_use


def test_no_id_of_an_account_a_transaction_or_a_case_is_written(tried):
    """The totals go through the driver, where the column lineage cannot follow them (governance/tests/test_column_lineage.py)."""
    text = {str(value) for r in tried[1].values() for value in r}
    assert not text & {*MOVES, *"abmnxyzuvwkl", "c1", "c2", "c3"}


def before(tried):
    return [(r["experiment_id"], r["split"], r["rule_id"], r["param_set_id"], r["is_in_use"], r["is_suggested"]) for r in tried[1].values()]


def test_the_holdout_is_measured_for_the_sets_that_matter_and_only_once(spark, tried):
    code, rows, _ = run_job(spark, "confirm", before(tried))
    assert code == 0 and set(rows) == {("R2", "in=100"), ("R2", "in=1000"), ("CYCLE", "14"), ("CYCLE", "14 falling")}
    assert {(r["split"], r["n_cases"]) for r in rows.values()} == {(E.HOLDOUT, 1)} and rows["R2", "in=1000"]["n_cases_found"] == 1
    assert {name for name, r in rows.items() if r["is_suggested"]} == {("R2", "in=1000"), ("CYCLE", "14 falling")}      # as on dev, never chosen again
    again = [*before(tried), ("another", E.HOLDOUT, "R2", "in=100", True, False)]
    assert run_job(spark, "confirm", again) == (1, {}, [])


def test_the_holdout_is_not_spent_when_another_version_runs_by_now(spark, tried):
    """The suggestion was merged as the version in use before it was confirmed: there is nothing left to compare it with."""
    changed = [(*row[:4], row[5], row[5]) for row in before(tried)]
    assert run_job(spark, "confirm", changed) == (1, {}, [])


def test_an_experiment_is_closed_once_it_is_confirmed(spark, tried):
    assert run_job(spark, "try", [("exp1", E.HOLDOUT, "R2", "in=100", True, False)]) == (1, {}, [])


def test_the_numbers_of_the_holdout_are_not_said_when_they_are_not_kept(spark, tried, monkeypatch):
    said = []
    monkeypatch.setattr(J, "_gate_and_write", lambda *args: 1)
    monkeypatch.setattr(J, "_say", lambda *args: said.append(args))
    monkeypatch.setattr(J.Log, "info", lambda self, message, **fields: said.append(message) if message == "set tried" else None)
    assert run_job(spark, "confirm", before(tried))[0] == 1 and said == []


def test_nothing_is_confirmed_before_it_was_tried(spark, tried):
    assert run_job(spark, "confirm") == (1, {}, [])
    assert run_job(spark, "confirm", [("another", *row[1:]) for row in before(tried)]) == (1, {}, [])


def test_an_alert_on_a_transaction_without_a_label_stops_the_test(spark):
    assert run_job(spark, "try", labels=set(MOVES) - {"q2"}) == (1, {}, [])


def test_trying_does_not_need_a_label_of_the_holdout(spark, tried):
    code, rows, _ = run_job(spark, "try", labels={i for i, (day, *_) in MOVES.items() if day <= 20})
    assert code == 0 and [r["tp"] for r in rows.values()] == [r["tp"] for r in tried[1].values()]
