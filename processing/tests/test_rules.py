"""The rules of UC3 on hand-made transfers. A letter is an account; None is outside the system."""
import datetime as dt
from decimal import Decimal

import pytest
import yaml

from aml_processing import rules as R

TRANSACTION = "txn_id string, business_date date, from_account_key string, to_account_key string, amount_base decimal(18,4)"
SEEN = "account_key string, cpty_account_key string, direction string, first_date date"
R2 = R.Rule("R2", "1", {"window_days": 2, "min_amount_in": 1000, "min_out_share": 0.9}, "flow")
R3 = R.Rule("R3", "1", {"window_days": 1, "min_new_counterparties": 3})
R5_R2 = R.Rule("R5_R2", "1", {"window_days": 2, "min_amount_in": 700, "min_out_share": 0.9}, "flow")
R5_R3 = R.Rule("R5_R3", "1", {"window_days": 1, "min_new_counterparties": 2})
RISK = "account_key string, business_date date, risk_score double, risk_tier string"


def d(day: int) -> dt.date:
    return dt.date(2025, 1, 1) + dt.timedelta(days=day - 1)


def raised(spark, rules, tx, first_seen=(), first=1, last=31, risk=None):
    """tx: (id, day, from, to, amount). first_seen: (account, counterparty, direction, day). risk: (account, day, score, tier). Returns (rule, account, day) -> alert."""
    transaction = spark.createDataFrame([(i, d(day), frm, to, Decimal(str(amount))) for i, day, frm, to, amount in tx], TRANSACTION)
    seen = spark.createDataFrame([(a, b, direction, d(day)) for a, b, direction, day in first_seen], SEEN)
    return {(r["rule_id"], r["account_key"], r["business_date"].day): r for r in
            R.alerts(transaction, seen, rules, d(first), d(last), None if risk is None else spark.createDataFrame([(a, d(day), float(s), t) for a, day, s, t in risk], RISK)).collect()}


def test_money_that_comes_in_and_leaves_the_next_day_is_an_alert_with_its_evidence(spark):
    found = raised(spark, [R2], [("t1", 5, "x", "mule", 600), ("t2", 5, "y", "mule", 500), ("t3", 6, "mule", "boss", 1000)])
    [alert] = found.values()
    assert list(found) == [("R2", "mule", 6)]                 # the day the money left, not the day it came
    assert alert["txn_ids"] == ["t1", "t2", "t3"]
    assert alert["observed_value"] == {"amount_in": 1100.0, "amount_out": 1000.0, "out_share": pytest.approx(1000 / 1100)}
    assert alert["threshold"] == {"window_days": 2.0, "min_amount_in": 1000.0, "min_out_share": 0.9}
    assert (alert["detector"], alert["rule_version"], alert["variant"], alert["is_shadow"]) == ("RULE", "1", "flow", False)


@pytest.mark.parametrize("why, tx", [
    ("too little came in", [("t1", 5, "x", "a", 999), ("t2", 5, "a", "b", 999)]),
    ("too much stayed", [("t1", 5, "x", "a", 1000), ("t2", 5, "a", "b", 899)]),
    ("it left after the window", [("t1", 5, "x", "a", 1000), ("t2", 7, "a", "b", 1000)]),
    ("it left before the money came: only 1 left after it", [("t0", 5, "a", "b", 950), ("t1", 6, "x", "a", 1000), ("t2", 6, "a", "b", 1)]),
    ("a salary that is spent: both ends outside", [("t1", 5, None, "a", 5000), ("t2", 5, "a", None, 5000)]),
    ("money sent to itself", [("t1", 5, "a", "a", 5000)]),
])
def test_what_is_not_a_pass_through(spark, why, tx):
    assert raised(spark, [R2], tx) == {}, why


def test_the_thresholds_themselves_are_enough(spark):
    assert list(raised(spark, [R2], [("t1", 5, "x", "a", 1000), ("t2", 5, "a", "b", 900)])) == [("R2", "a", 5)]


def test_the_same_money_is_one_alert(spark):
    tx = [("t1", 5, "x", "a", 1000), ("t2", 5, "a", "b", 950), ("t3", 6, "a", "b", 1)]
    assert list(raised(spark, [R2], tx)) == [("R2", "a", 5)]
    more = [*tx, ("t4", 6, "y", "a", 1000), ("t5", 6, "a", "b", 950)]           # new money the next day, also passed on: another alert
    assert list(sorted(raised(spark, [R2], more))) == [("R2", "a", 5), ("R2", "a", 6)]


def test_a_window_reaches_back_before_the_first_day_and_an_alert_belongs_to_one_period_only(spark):
    tx = [("t1", 5, "x", "a", 1000), ("t2", 6, "a", "b", 1000)]
    assert list(raised(spark, [R2], tx, first=6, last=10)) == [("R2", "a", 6)]
    assert raised(spark, [R2], tx, first=1, last=5) == {}


def test_three_new_counterparties_on_a_day_in_one_direction(spark):
    tx = [("t1", 5, "x", "b", 10), ("t2", 5, "x", "c", 10), ("t3", 5, "x", "e", 10), ("t4", 5, "x", "e", 10), ("old", 5, "x", "o", 10), ("in", 5, "n", "x", 10)]
    first_seen = [("x", "b", "OUT", 5), ("x", "c", "OUT", 5), ("x", "e", "OUT", 5), ("x", "o", "OUT", 2), ("x", "n", "IN", 5), ("b", "x", "IN", 5)]
    found = raised(spark, [R3], tx, first_seen)
    assert list(found) == [("R3", "x", 5)]
    alert = found["R3", "x", 5]
    assert alert["observed_value"] == {"n_new_in": 1.0, "n_new_out": 3.0}
    assert alert["txn_ids"] == ["t1", "t2", "t3", "t4"]         # neither the known counterparty nor the direction that has too few


def test_two_in_and_two_out_are_not_three(spark):
    tx = [("t1", 5, "x", "b", 10), ("t2", 5, "x", "c", 10), ("t3", 5, "e", "x", 10), ("t4", 5, "f", "x", 10)]
    assert raised(spark, [R3], tx, [("x", "b", "OUT", 5), ("x", "c", "OUT", 5), ("x", "e", "IN", 5), ("x", "f", "IN", 5)]) == {}


def test_paying_back_accounts_that_paid_before_is_not_dealing_with_new_ones(spark):
    tx = [(f"t{c}", 20, "x", c, 10) for c in "bce"]
    paid_before = [("x", c, "IN", 3) for c in "bce"]
    assert raised(spark, [R3], tx, [*paid_before, *[("x", c, "OUT", 20) for c in "bce"]], first=15) == {}


def test_a_longer_window_adds_up_the_days_and_ends_on_a_day_with_a_new_one(spark):
    rule = R.Rule("R3", "2", {"window_days": 7, "min_new_counterparties": 3}, is_shadow=True)
    tx = [("t1", 1, "x", "b", 10), ("t2", 4, "x", "c", 10), ("t3", 7, "x", "e", 10), ("later", 9, "x", "e", 10)]
    found = raised(spark, [rule], tx, [("x", "b", "OUT", 1), ("x", "c", "OUT", 4), ("x", "e", "OUT", 7)])
    assert list(found) == [("R3", "x", 7)]
    assert found["R3", "x", 7]["is_shadow"] is True and found["R3", "x", 7]["txn_ids"] == ["t1", "t2", "t3"]


def test_a_hit_without_its_transactions_keeps_an_empty_list_for_the_gate_to_refuse(spark):
    found = raised(spark, [R3], [("t1", 9, "q", "r", 1)], [("x", c, "OUT", 5) for c in "bce"])
    assert found["R3", "x", 5]["txn_ids"] == []


def test_the_id_is_stable_and_differs_by_version(spark):
    tx = [("t1", 5, "x", "a", 1000), ("t2", 5, "a", "b", 1000)]
    [one], [again] = raised(spark, [R2], tx).values(), raised(spark, [R2], tx, first=5, last=5).values()
    [other] = raised(spark, [R.Rule("R2", "2", R2.params, "flow")], tx).values()
    assert one["alert_id"] == again["alert_id"] != other["alert_id"] and len(one["alert_id"]) == 32


# --- R5: lower thresholds for a customer of high risk -----------------------------------------------------------------------------------------

SMALL = [("t1", 5, "x", "mule", 800), ("t2", 6, "mule", "boss", 800)]                    # too little for R2, enough for R5


def test_a_customer_of_high_risk_is_caught_by_a_lower_threshold(spark):
    [alert] = raised(spark, [R2, R5_R2], SMALL, risk=[("mule", 5, 62, "HIGH")]).values()
    assert (alert["rule_id"], alert["account_key"], alert["business_date"], alert["txn_ids"]) == ("R5_R2", "mule", d(6), ["t1", "t2"])
    assert alert["observed_value"] == {"amount_in": 800.0, "amount_out": 800.0, "out_share": 1.0, "risk_score": 62.0} and alert["threshold"]["min_amount_in"] == 700.0


@pytest.mark.parametrize("risk, why", [
    ([("mule", 5, 40, "MEDIUM")], "only HIGH counts"),
    ([("mule", 6, 62, "HIGH")], "the tier of the day itself is made with the money of the alert"),
    ([("mule", 4, 62, "HIGH")], "no longer HIGH the day before"),
    ([("boss", 5, 62, "HIGH")], "somebody else"),
    ([], "nobody has a tier"),
])
def test_the_lower_threshold_is_only_for_who_was_of_high_risk_the_day_before(spark, risk, why):
    assert raised(spark, [R2, R5_R2], SMALL, risk=risk) == {}, why


def test_what_the_rule_itself_raised_is_not_raised_again(spark):
    big = [("t1", 5, "x", "mule", 1500), ("t2", 6, "mule", "boss", 1500)]
    high = [("mule", 5, 62, "HIGH")]
    assert list(raised(spark, [R2, R5_R2], big, risk=high)) == [("R2", "mule", 6)]
    trial = R.Rule("R2", "9", R2.params, "flow", is_shadow=True)
    assert set(raised(spark, [trial, R5_R2], big, risk=high)) == {("R2", "mule", 6), ("R5_R2", "mule", 6)}     # nobody sees the alert of a version on trial


def test_two_new_counterparties_are_enough_for_a_customer_of_high_risk(spark):
    tx = [("t1", 5, "a", "p1", 10), ("t2", 5, "a", "p2", 10)]
    seen = [("a", "p1", "OUT", 5), ("a", "p2", "OUT", 5)]
    assert list(raised(spark, [R3, R5_R3], tx, seen, risk=[("a", 4, 60, "HIGH")])) == [("R5_R3", "a", 5)]


def test_a_rule_for_high_risk_without_the_tiers_is_an_error_and_not_silence(spark):
    with pytest.raises(R.RuleError, match="R5_R2"):
        raised(spark, [R2, R5_R2], SMALL)


# --- reference/rules.yaml ----------------------------------------------------------------------------------------------------------------

def test_the_rules_of_the_repository():
    rules = R.load_rules("AMLGENTEX")
    assert [(r.rule_id, r.version, r.is_shadow) for r in rules] == [("R2", "1", True), ("R2", "2", False), ("R3", "1", False),
                                                                    ("R5_R2", "1", False), ("R5_R3", "1", True)]
    assert R.lookback_days(rules) == 4


def test_the_rules_for_high_risk_only_lower_the_size_of_their_rule():
    """Document 02: 30 percent lower. The window and the share say what the pattern is, so they stay; 30 percent less than 3 accounts is 2.1, so R5_R3 has 2."""
    rules = {r.rule_id: r.params for r in R.load_rules("AMLGENTEX") if (r.rule_id, r.version) != ("R2", "1")}
    assert rules["R5_R2"] == {**rules["R2"], "min_amount_in": rules["R2"]["min_amount_in"] * 0.7}
    assert rules["R5_R3"] == {**rules["R3"], "min_new_counterparties": round(rules["R3"]["min_new_counterparties"] * 0.7)}


def test_a_rule_of_the_repository_has_one_version_in_use():
    in_use = [r.rule_id for r in R.load_rules("AMLGENTEX") if not r.is_shadow]
    assert sorted(in_use) == sorted(set(in_use))                 # two would raise the same money twice


ENTRY = {"rule_id": "R3", "source": "AMLGENTEX", "version": "1", "status": "ACTIVE", "params": {"window_days": 1, "min_new_counterparties": 3}}


@pytest.mark.parametrize("change, says", [
    ({"rule_id": "R9"}, "no such rule"), ({"params": {"window_days": 1}}, "its parameters must be"), ({"status": "OFF"}, "status 'OFF'"),
    ({"params": {"window_days": 1.5, "min_new_counterparties": 3}}, "a whole one"), ({"params": {"window_days": 1, "min_new_counterparties": 0}}, "above 0"),
    ({"source": "IBM"}, "no rule for AMLGENTEX"), (None, "there twice"),
])
def test_a_mistake_in_the_file_stops_the_job(tmp_path, change, says):
    path = tmp_path / "rules.yaml"
    path.write_text(yaml.safe_dump({"rules": [ENTRY, dict(ENTRY)] if change is None else [{**ENTRY, **change}]}))
    with pytest.raises(R.RuleError, match=says):
        R.load_rules("AMLGENTEX", str(path))
