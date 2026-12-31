"""The threshold test of UC6: the grid of the repository, the choice, and the totals of one set."""
import datetime as dt

import pytest
import yaml

from aml_processing import experiment as E
from aml_processing.rules import RuleError

REPOSITORY = E.load_grid()
A, B = E.Period(dt.date(2025, 1, 1), dt.date(2025, 1, 10)), E.Period(dt.date(2025, 1, 11), dt.date(2025, 1, 20))


def written(tmp_path, **change):
    with open(E.os.path.join(E.reference_dir(), "threshold_grid.yaml")) as handle:
        said = yaml.safe_load(handle)
    path = tmp_path / "grid.yaml"
    path.write_text(yaml.safe_dump({**said, **change}))
    return str(path)


def test_the_grid_of_the_repository_holds_what_runs_and_keeps_the_last_eight_weeks_apart():
    assert REPOSITORY.in_use == {("R2", "min_amount_in=1000,min_out_share=0.9,window_days=2"), ("R3", "min_new_counterparties=3,window_days=1"),
                                 ("CYCLE", "max_accounts=5,window_days=14"), ("SCATTER_GATHER", "min_middlemen=2,window_days=14")}
    dev, holdout = REPOSITORY.periods[E.DEV], REPOSITORY.periods[E.HOLDOUT]
    assert holdout.days == 56 and holdout.last == dt.date(2025, 12, 31) and dev.last == holdout.first - dt.timedelta(days=1)
    assert len(REPOSITORY.sets) == 61


@pytest.mark.parametrize("change", [
    {"holdout": {"first_day": dt.date(2025, 11, 5), "last_day": dt.date(2025, 12, 31)}},                      # a day in both
    {"grid": {"R2": {"window_days": [2], "min_amount_in": [1000], "min_out_share": [0.9]}}},                  # rules that run are missing
    {"grid": {"R9": {"window_days": [2]}}},
    {"grid": {"R3": {"window_days": [1, 1], "min_new_counterparties": [3]}}},
])
def test_a_mistake_in_the_grid_stops_the_job(tmp_path, change):
    with pytest.raises(RuleError):
        E.load_grid(written(tmp_path, **change))


def test_a_value_that_the_detection_refuses_is_refused_here(tmp_path):
    with open(E.os.path.join(E.reference_dir(), "threshold_grid.yaml")) as handle:
        grid = yaml.safe_load(handle)["grid"]
    with pytest.raises(RuleError, match="max_accounts"):
        E.load_grid(written(tmp_path, grid={**grid, "CYCLE": {"window_days": [14], "max_accounts": [5, 9]}}))


def test_another_file_is_another_experiment(tmp_path):
    assert E.load_grid(written(tmp_path)).experiment_id != REPOSITORY.experiment_id


def scored(n_alerts, tp, *cases):
    return E.Score(n_alerts, tp, 0, 0, 0, frozenset(cases))


def test_the_suggestion_keeps_the_cases_and_then_wants_the_most_right_alerts():
    scores = {("R", "now"): scored(100, 10, "c1", "c2"), ("R", "sharp"): scored(10, 9, "c1"), ("R", "good"): scored(50, 10, "c1", "c3"), ("R", "wide"): scored(500, 60, "c1", "c2", "c3"),
              ("S", "now"): scored(0, 0), ("S", "same"): scored(0, 0)}
    now, cases = frozenset({("R", "now"), ("S", "now")}), frozenset({"c1", "c2", "c3"})
    assert E.suggested(scores, now, cases) == {("R", "good"), ("S", "now")}                      # sharp loses a case; two that are equal: what runs stays
    # a case that did not begin in the period does not count: good is left with one case
    assert E.suggested(scores, now, frozenset({"c1", "c2"})) == {("R", "wide"), ("S", "now")}


def test_the_totals_of_one_set(spark):
    alerts = spark.createDataFrame([("a", ["s1", "n1"]), ("b", ["n1", "n2"]), ("c", ["s2", "s0"])], "alert_id string, txn_ids array<string>")
    labels = spark.createDataFrame([("s0", 9, True, "old"), ("s1", 12, True, "c1"), ("s2", 13, True, "c1"), ("n1", 12, False, None), ("n2", 14, False, None)],
                                   "txn_id string, day int, is_sar boolean, pattern_id string").selectExpr("txn_id", "date_add(DATE'2024-12-31', day) AS business_date", "is_sar", "pattern_id")
    assert E.score(alerts, labels, B) == E.Score(3, 2, 4, 2, 0, frozenset({"c1", "old"}))         # s0 is before the period: evidence, but not counted
    lost = alerts.union(spark.createDataFrame([("d", None)], alerts.schema))
    assert E.score(lost, labels, B).unlabelled == 1 and E.score(alerts, labels.where("txn_id <> 'n2'"), B).unlabelled == 1


def test_a_row_says_what_only_this_rule_caught():
    grid = E.Grid("x", "AMLGENTEX", {E.DEV: A, E.HOLDOUT: B}, [E.R.Rule("R", "1", {"p": 1}), E.R.Rule("S", "1", {"q": 2})], frozenset({("R", "1"), ("S", "1")}))
    scores = {("R", "1"): E.Score(20, 5, 30, 6, 0, frozenset({"c1", "c2", "old"})), ("S", "1"): E.Score(0, 0, 0, 0, 0, frozenset({"c2"}))}
    first, second = E.rows(grid, E.DEV, grid.sets, scores, frozenset({("R", "1")}), frozenset({"c1", "c2", "c3", "c4"}), 12)
    assert (first["alerts_per_day"], first["precision"], first["recall"], first["case_recall"], first["n_cases_only_it"]) == (2.0, 0.25, 0.5, 0.5, 1)
    assert first["is_suggested"] and not second["is_suggested"] and second["precision"] is None
