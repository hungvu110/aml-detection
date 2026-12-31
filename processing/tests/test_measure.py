"""UC6 on a handful of alerts, small enough to count by hand."""
import datetime as dt

import pytest

from aml_processing import measure as M

JAN, FEB = (dt.date(2025, 1, 1), dt.date(2025, 1, 31)), (dt.date(2025, 2, 1), dt.date(2025, 2, 28))
BOTH = (JAN[0], FEB[1])


def day(n):
    """Day n of January; 32 is 1 February."""
    return dt.date(2025, 1, 1) + dt.timedelta(days=n - 1)


# transaction: (day, is it laundering, its case)
TXNS = {"s1": (5, "c1"), "s2": (6, "c1"), "s3": (33, "c2"), "s4": (20, "c3"), "n1": (5, None), "n2": (7, None), "n3": (34, None), "n4": (35, None)}
# alert: (rule, version, account, day, its transactions, shadow)
ALERTS = {"a1": ("R2", "1", "x", 6, ["s1", "n1"], False), "a2": ("R3", "1", "y", 6, ["s1", "s2"], False), "a3": ("R3", "1", "z", 7, ["n2"], False),
          "a4": ("R3", "1", "z", 35, ["n3", "n4"], False), "a5": ("R2", "2", "w", 33, ["s1", "s3"], True)}
CASES = {"c1": ("cycle", 5), "c2": ("cycle", 33), "c3": ("fan_in", 20)}


def frames(spark):
    alerts = spark.createDataFrame([(k, rule, version, account, day(d), txns, shadow) for k, (rule, version, account, d, txns, shadow) in ALERTS.items()],
                                   "alert_id string, rule_id string, rule_version string, account_key string, business_date date, txn_ids array<string>, is_shadow boolean")
    labels = spark.createDataFrame([(t, day(d), case is not None, case) for t, (d, case) in TXNS.items()],
                                   "txn_id string, business_date date, is_sar boolean, pattern_id string")
    bad_days = spark.createDataFrame([("x", day(5)), ("y", day(6)), ("q", day(20)), ("w", day(33))], "account_key string, business_date date").selectExpr("*", "true AS is_sar_day")
    active = spark.createDataFrame([(a, day(d)) for a in "xyzwq" for d in (5, 33)] + [("p", day(5))], "account_key string, business_date date")
    cases = spark.createDataFrame([(c, a, kind, day(d)) for c, (kind, d) in CASES.items() for a in ("x", "y")],
                                  "pattern_id string, account_key string, pattern_type string, first_date date")
    normal = spark.createDataFrame([("z", "single", "n0"), ("z", "single", "n1"), ("z", "fan_out", "n2"), ("x", "single", "n3"), ("p", "fan_out", "n4")],
                                   "account_key string, pattern_type string, pattern_id string")
    return alerts, labels, bad_days, active, cases, normal


@pytest.fixture(scope="module")
def performance(spark):
    alerts, labels, bad_days, active, _, _ = frames(spark)
    rows = M.rule_performance(alerts, M.evidence(alerts, labels), labels, bad_days, active, M.periods(spark, *BOTH)).collect()
    return {(r["rule_id"], r["rule_version"], r["level"], r["period_start"], r["period_end"]): r for r in rows}


def numbers(row):
    return tuple(row[c] for c in ("n_alerts", "tp", "fp", "n_true", "n_population", "unique_tp"))


def test_the_periods_are_the_months_and_the_whole(spark):
    assert [tuple(r) for r in M.periods(spark, *BOTH).collect()] == [JAN, FEB, BOTH]
    assert [tuple(r) for r in M.periods(spark, *JAN).collect()] == [JAN]
    assert [tuple(r) for r in M.periods(spark, day(20), day(40)).collect()] == [(day(20), day(31)), (day(32), day(40)), (day(20), day(40))]


def test_an_alert_is_right_when_one_of_its_transactions_is_laundering(performance):
    assert numbers(performance["R2", "1", "ALERT", *BOTH]) == (1, 1, 0, None, None, None)
    row = performance["R3", "1", "ALERT", *BOTH]
    assert numbers(row) == (3, 1, 2, None, None, None) and row["precision"] == pytest.approx(1 / 3) and row["recall"] is None


def test_transactions_are_counted_once_and_compared_with_all_of_the_period(performance):
    row = performance["R3", "1", "TXN", *BOTH]
    assert numbers(row) == (3, 2, 3, 4, 8, 1)                    # s1 is also found by R2, s2 is not
    assert (row["precision"], row["recall"], row["base_rate"]) == (pytest.approx(0.4), pytest.approx(0.5), pytest.approx(0.5))
    assert numbers(performance["R2", "1", "TXN", *JAN]) == (1, 1, 1, 3, 5, 0)


def test_an_account_is_right_when_it_laundered_in_the_period(performance):
    assert numbers(performance["R3", "1", "ACCOUNT", *JAN]) == (2, 1, 1, 3, 6, 1)          # y did, z did not; x, y and q did
    assert numbers(performance["R3", "1", "ACCOUNT", *FEB]) == (1, 0, 1, 1, 5, 0)


def test_the_system_as_a_whole_leaves_out_what_is_on_trial(performance):
    row = performance[M.ALL, M.ALL, "TXN", *BOTH]
    assert numbers(row) == (4, 2, 4, 4, 8, None)                 # s3 was only found by the version on trial
    on_trial = performance["R2", "2", "TXN", *BOTH]              # which is measured all the same
    assert (on_trial["tp"], on_trial["unique_tp"]) == (2, 1)     # s1 is no news: version 1 of the same rule, which is in use, finds it too


def test_a_rule_without_an_alert_in_a_month_has_a_row_that_says_so(performance):
    row = performance["R2", "1", "TXN", *FEB]
    assert numbers(row) == (0, 0, 0, 1, 3, 0) and row["precision"] is None and row["recall"] == 0
    assert len(performance) == 4 * 3 * 3                         # three rule versions and the whole, three levels, three periods


def test_a_transaction_without_a_label_is_seen(spark):
    alerts, labels, *_ = frames(spark)
    assert M.without_label(M.evidence(alerts, labels.where("txn_id <> 'n2'"))) == 1
    assert M.without_label(M.evidence(alerts, labels)) == 0


def test_the_coverage_of_a_typology_says_which_rule_caught_how_many_cases(spark):
    alerts, labels, _, _, cases, _ = frames(spark)
    rows = {(r["typology"], r["period_start"], r["period_end"]): r for r in M.typology_coverage(M.evidence(alerts, labels), cases, M.periods(spark, *BOTH)).collect()}
    cycle = rows["cycle", *BOTH]
    assert (cycle["n_true"], cycle["n_detected"], cycle["recall"], cycle["detected_by"]) == (2, 1, 0.5, {"R2": 1, "R3": 1})      # c2 only by the one on trial
    fan_in = rows["fan_in", *JAN]
    assert (fan_in["n_true"], fan_in["n_detected"], fan_in["detected_by"]) == (1, 0, {})
    assert (rows[M.ALL, *BOTH]["n_true"], rows[M.ALL, *BOTH]["n_detected"]) == (3, 1)
    assert ("fan_in", *FEB) not in rows


def test_false_alerts_by_what_the_account_normally_does(spark):
    alerts, labels, _, active, _, normal = frames(spark)
    rows = {(r["rule_id"], r["rule_version"], r["normal_pattern_type"], r["period_start"], r["period_end"]): r
            for r in M.fp_by_normal_pattern(alerts, M.evidence(alerts, labels), normal, active, M.periods(spark, *BOTH)).collect()}
    single = rows["R3", "1", "single", *BOTH]                    # both false alerts are on z, which is in two single patterns and counts once
    assert (single["n_fp"], single["share_of_fp"], single["share_of_accounts"]) == (2, 1.0, pytest.approx(2 / 6))
    assert rows["R3", "1", "fan_out", *FEB]["n_fp"] == 1
    assert not [k for k in rows if k[0] == "R2"]                 # no false alert


def test_an_account_without_a_normal_pattern_is_not_lost(spark):
    alerts, labels, _, active, _, normal = frames(spark)
    rows = M.fp_by_normal_pattern(alerts, M.evidence(alerts, labels), normal.where("account_key <> 'z'"), active, M.periods(spark, *JAN)).collect()
    assert {(r["rule_id"], r["normal_pattern_type"], r["n_fp"]) for r in rows} == {("R3", M.NONE, 1), (M.ALL, M.NONE, 1)}


HITS = [("a", "e1", "MATCH"), ("a", "e9", "MATCH"), ("b", "e2", "REVIEW"), ("c", "e9", "MATCH"), ("n", "e9", "MATCH"), ("m", "e8", "REVIEW")]
TRUTH = [("a", "e1", "TYPO"), ("b", "e2", "TYPO"), ("c", "e3", "ALIAS"), ("d", "e4", "ALIAS")]


def test_the_screening_finds_the_planted_entity_or_misses_it(spark):
    hits = spark.createDataFrame(HITS, "account_key string, entity_id string, match_class string")
    truth = spark.createDataFrame(TRUTH, "account_key string, planted_entity_id string, perturbation_type string")
    rows = {r["perturbation_type"]: r for r in M.screening_performance(hits, truth).collect()}

    def counts(kind):
        return tuple(rows[kind][c] for c in ("n_true", "n_match", "n_review", "n_missed"))

    assert counts("TYPO") == (2, 1, 1, 0) and counts("ALIAS") == (2, 0, 0, 2)        # c has a match, with somebody else
    assert counts(M.ALL) == (4, 1, 1, 2)
    whole = rows[M.ALL]
    assert (whole["recall_match"], whole["recall_any"]) == (0.25, 0.5)
    assert (whole["n_accounts_match"], whole["precision_match"]) == (3, pytest.approx(1 / 3))      # a, c and n have a match; only that of a is right
    assert rows["TYPO"]["n_accounts_match"] is None and rows["TYPO"]["precision_match"] is None
