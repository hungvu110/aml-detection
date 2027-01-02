"""The rules of UC3 on hand-made transfers. A letter is an account; None is outside the system."""
import datetime as dt
from decimal import Decimal

import pytest
import yaml

from aml_processing import rules as R

TRANSACTION = ("txn_id string, business_date date, txn_ts timestamp, source_partition string, from_account_key string, to_account_key string, from_bank string, "
               "to_bank string, amount_base decimal(18,4), payment_type string")
BANK = "variant string, bank_id string, bank_category string"
SEEN = "account_key string, cpty_account_key string, direction string, first_date date"
R2 = R.Rule("R2", "1", {"window_days": 2, "min_amount_in": 1000, "min_out_share": 0.9}, "flow")
R3 = R.Rule("R3", "1", {"window_days": 1, "min_new_counterparties": 3})
R5_R2 = R.Rule("R5_R2", "1", {"window_days": 2, "min_amount_in": 700, "min_out_share": 0.9}, "flow")
R5_R3 = R.Rule("R5_R3", "1", {"window_days": 1, "min_new_counterparties": 2})
RISK = "account_key string, business_date date, risk_score double, risk_tier string"


def d(day: int) -> dt.date:
    return dt.date(2025, 1, 1) + dt.timedelta(days=day - 1)


def raised(spark, rules, tx, first_seen=(), first=1, last=31, risk=None, crypto=None):
    """tx: (id, day, from, to, amount[, hour[, payment type]]). first_seen: (account, counterparty, direction, day). risk: (account, day, score, tier).
    crypto: the accounts whose bank is a crypto exchange; each account has a bank of its own. Returns (rule, account, day) -> alert."""
    def row(i, day, frm, to, amount, hour=0, kind="TRANSFER"):
        at = dt.datetime.combine(d(day), dt.time(hour))
        return i, d(day), at, "p", frm, to, frm and f"bank of {frm}", to and f"bank of {to}", Decimal(str(amount)), kind

    transaction = spark.createDataFrame([row(*t) for t in tx], TRANSACTION)
    bank = None
    if crypto is not None:
        accounts = {a for t in tx for a in t[2:4] if a}
        # the other variant has a bank with the same number and another category: the numbers mean something inside one variant only
        bank = spark.createDataFrame([(v, f"bank of {a}", "CRYPTO_EXCHANGE" if (a in crypto) == (v == "p") else "BANK") for a in accounts for v in ("p", "q")], BANK)
    seen = spark.createDataFrame([(a, b, direction, d(day)) for a, b, direction, day in first_seen], SEEN)
    return {(r["rule_id"], r["account_key"], r["business_date"].day): r for r in
            R.alerts(transaction, seen, rules, d(first), d(last), None if risk is None else spark.createDataFrame([(a, d(day), float(s), t) for a, day, s, t in risk], RISK),
                     bank).collect()}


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


# --- what IBM needs: the hours of its transactions, and limits that fit its accounts -----------------------------------------------------------

CAPPED = R.Rule("R2", "1", {"window_days": 2, "min_amount_in": 1000, "min_out_share": 0.9, "max_out_share": 1.1}, "flow")


def test_with_hours_what_left_earlier_on_the_same_day_does_not_count(spark):
    assert raised(spark, [R2], [("t1", 5, "a", "b", 1000, 9), ("t2", 5, "x", "a", 1000, 15)]) == {}
    assert list(raised(spark, [R2], [("t1", 5, "x", "a", 1000, 9), ("t2", 5, "a", "b", 1000, 15)])) == [("R2", "a", 5)]


def test_an_account_that_sends_far_more_than_it_received_only_has_money_of_its_own(spark):
    tx = [("t1", 5, "x", "a", 1000), ("t2", 5, "a", "b", 1101)]
    assert raised(spark, [CAPPED], tx) == {} and list(raised(spark, [R2], tx)) == [("R2", "a", 5)]
    assert list(raised(spark, [CAPPED], [tx[0], ("t2", 5, "a", "b", 1100)])) == [("R2", "a", 5)]


SENDERS = R.Rule("R3", "1", {"window_days": 1, "min_new_counterparties": 2, "min_new_senders": 3})


def test_new_senders_can_have_a_limit_of_their_own(spark):
    """A shop is paid by many new accounts every day; an account that pays many new ones is rare."""
    def seen(senders, receivers):
        return ([(f"i{n}", 5, f"s{n}", "a", 10) for n in range(senders)] + [(f"o{n}", 5, "a", f"r{n}", 10) for n in range(receivers)],
                [("a", f"s{n}", "IN", 5) for n in range(senders)] + [("a", f"r{n}", "OUT", 5) for n in range(receivers)])
    assert raised(spark, [SENDERS], *seen(2, 1)) == {}
    assert raised(spark, [SENDERS], *seen(3, 0))["R3", "a", 5]["txn_ids"] == ["i0", "i1", "i2"]
    assert raised(spark, [SENDERS], *seen(2, 2))["R3", "a", 5]["txn_ids"] == ["o0", "o1"]          # two senders are not enough to be evidence


def test_on_the_first_days_of_a_source_everybody_is_new(spark):
    """`q` begins on day 10: an account key names its source and partition first."""
    rule = R.Rule("R3", "1", {"window_days": 1, "min_new_counterparties": 2, "warm_up_days": 2})
    tx, first_seen = [], []
    for part, day in (("p", 1), ("p", 2), ("p", 3), ("p", 11), ("q", 10), ("q", 11), ("q", 12)):
        a = f"ibm|{part}|1|a"
        for n in (1, 2):
            tx.append((f"{part}{day}{n}", day, a, f"ibm|{part}|1|{day}{n}", 10))
            first_seen.append((a, f"ibm|{part}|1|{day}{n}", "OUT", day))
    found = raised(spark, [rule], tx, first_seen)
    assert sorted((account[4], day) for _, account, day in found) == [("p", 3), ("p", 11), ("q", 12)]
    assert sorted(day for _, _, day in raised(spark, [rule], tx, first_seen, first=11, last=12)) == [11, 12]     # the start is found when a later day is run alone


R1 = R.Rule("R1", "1", {"window_days": 2, "min_deposits": 3, "report_limit": 10000, "min_limit_share": 0.8})


def cash(i, day, amount, who="a", kind="CASH"):
    return i, day, f"payer{i}", who, amount, 12, kind


def test_cash_split_under_the_reporting_limit(spark):
    tx = [cash("t1", 5, 8000), cash("t2", 5, 9999), cash("t3", 6, 9000), cash("t4", 6, 10000), cash("t5", 6, 7999), cash("t6", 6, 9000, kind="WIRE"), cash("t7", 6, 9000, who="b")]
    [alert] = raised(spark, [R1], tx).values()
    assert (alert["rule_id"], alert["account_key"], alert["business_date"], alert["txn_ids"]) == ("R1", "a", d(6), ["t1", "t2", "t3"])
    assert alert["observed_value"] == {"n_deposits": 3.0, "amount_in": 26999.0}


@pytest.mark.parametrize("why, tx", [
    ("one too few", [cash("t1", 5, 9000), cash("t2", 5, 9000)]),
    ("not within the window", [cash("t1", 5, 9000), cash("t2", 6, 9000), cash("t3", 7, 9000)]),
    ("cash that goes out", [(f"t{n}", 5, "a", f"b{n}", 9000, 12, "CASH") for n in range(3)]),
])
def test_what_is_not_split_cash(spark, why, tx):
    assert raised(spark, [R1], tx) == {}, why


def test_a_day_without_new_cash_does_not_raise_the_same_deposits_again(spark):
    assert list(raised(spark, [R1], [cash(f"t{n}", 5, 9000) for n in range(3)])) == [("R1", "a", 5)]


R4 = R.Rule("R4", "1", {"window_days": 1, "min_amount": 1000})


def test_large_dealings_with_a_crypto_exchange_in_both_directions(spark):
    tx = [("t1", 5, "a", "coin", 600), ("t2", 5, "coin", "a", 400), ("t3", 5, "a", "shop", 5000), ("t4", 5, "b", "coin", 999), ("t5", 5, "coin", "coin2", 9000)]
    [alert] = raised(spark, [R4], tx, crypto={"coin", "coin2"}).values()                # not the exchanges themselves, whose every transfer is of this kind
    assert (alert["rule_id"], alert["account_key"], alert["txn_ids"]) == ("R4", "a", ["t1", "t2"])
    assert alert["observed_value"] == {"amount_in": 400.0, "amount_out": 600.0, "n_transfers": 2.0}


def test_r4_without_the_banks_is_an_error_and_not_silence(spark):
    with pytest.raises(R.RuleError, match="R4"):
        raised(spark, [R4], [("t1", 5, "a", "coin", 5000)])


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


def test_the_rules_of_ibm():
    """R1 and R4 need its cash and its banks; R5 needs the risk tiers, which it does not have."""
    rules = R.load_rules("IBM")
    assert [(r.rule_id, r.version, r.is_shadow) for r in rules] == [("R1", "1", True), ("R2", "2", False), ("R3", "2", False), ("R6", "1", False), ("R4", "1", False)]
    assert R.lookback_days(rules) == 34


@pytest.mark.parametrize("source", ["AMLGENTEX", "IBM"])
def test_a_rule_of_the_repository_has_one_version_in_use(source):
    in_use = [r.rule_id for r in R.load_rules(source) if not r.is_shadow]
    assert sorted(in_use) == sorted(set(in_use))                 # two would raise the same money twice


ENTRY = {"rule_id": "R3", "source": "AMLGENTEX", "version": "1", "status": "ACTIVE", "params": {"window_days": 1, "min_new_counterparties": 3}}


@pytest.mark.parametrize("change, says", [
    ({"rule_id": "R9"}, "no such rule"), ({"params": {"window_days": 1}}, "its parameters must be"), ({"status": "OFF"}, "status 'OFF'"),
    ({"params": {"window_days": 1.5, "min_new_counterparties": 3}}, "a whole one"), ({"params": {"window_days": 1, "min_new_counterparties": 0}}, "above 0"),
    ({"params": {"window_days": 1, "min_new_counterparties": 3, "max_out_share": 2}}, "may be"), ({"params": {"window_days": 1, "min_new_counterparties": 3, "warm_up_days": 1.5}}, "a whole one"),
    ({"source": "IBM"}, "no rule for AMLGENTEX"), (None, "there twice"),
])
def test_a_mistake_in_the_file_stops_the_job(tmp_path, change, says):
    path = tmp_path / "rules.yaml"
    path.write_text(yaml.safe_dump({"rules": [ENTRY, dict(ENTRY)] if change is None else [{**ENTRY, **change}]}))
    with pytest.raises(R.RuleError, match=says):
        R.load_rules("AMLGENTEX", str(path))


def test_a_retired_version_does_not_run_and_is_still_checked(tmp_path):
    path = tmp_path / "rules.yaml"
    old = {**ENTRY, "version": "0", "status": "RETIRED"}
    path.write_text(yaml.safe_dump({"rules": [ENTRY, old]}))
    assert [r.version for r in R.load_rules("AMLGENTEX", str(path))] == ["1"]
    path.write_text(yaml.safe_dump({"rules": [{**old, "version": "1"}, ENTRY]}))
    with pytest.raises(R.RuleError, match="there twice"):
        R.load_rules("AMLGENTEX", str(path))
    path.write_text(yaml.safe_dump({"rules": [ENTRY, {**old, "params": {"window_days": 1}}]}))
    with pytest.raises(R.RuleError, match="its parameters must be"):
        R.load_rules("AMLGENTEX", str(path))


def test_a_long_window_gives_the_same_alert_for_one_day_as_for_a_month(spark):
    rule = R.Rule("R2", "2", {**R2.params, "window_days": 20}, "flow")
    tx = [("t1", 3, "x", "a", 1000), ("t2", 18, "a", "b", 950), ("t3", 25, "y", "c", 1000), ("t4", 31, "c", "d", 1000)]
    month = raised(spark, [rule], tx)
    assert sorted(month) == [("R2", "a", 18), ("R2", "c", 31)]
    assert {key: month[key]["txn_ids"] for key in month} == {key: alert["txn_ids"] for day in (18, 31) for key, alert in raised(spark, [rule], tx, first=day, last=day).items()}
    assert raised(spark, [rule], tx, first=19, last=30) == {}


def test_only_ach_hides_what_cheques_do(spark):
    """A cheque of 5 000 comes in and stays. By every type too little leaves; by ACH alone the money goes straight through."""
    tx = [("t1", 5, "x", "a", 1000, 8, "ACH"), ("t2", 5, "y", "a", 5000, 9, "CHEQUE"), ("t3", 6, "a", "b", 950, 8, "ACH")]
    assert raised(spark, [R2], tx) == {}
    [alert] = raised(spark, [R.Rule("R2", "2", {**R2.params, "ach_only": 1}, "flow")], tx).values()
    assert alert["txn_ids"] == ["t1", "t3"] and alert["threshold"]["ach_only"] == 1.0


def test_only_new_counterparties_by_ach(spark):
    """`r1` was met before, `r2` is paid by cheque on its first day, and `r3`, `r4` and `r5` are new and paid by ACH."""
    tx = [("t0", 4, "a", "r1", 10, 8, "CHEQUE")] + [(f"t{n}", 5, "a", f"r{n}", 10, 8, "CHEQUE" if n == 2 else "ACH") for n in range(1, 6)]
    seen = [("a", "r1", "OUT", 4)] + [("a", f"r{n}", "OUT", 5) for n in range(2, 6)]
    def rule(least):
        return R.Rule("R3", "2", {"window_days": 1, "min_new_counterparties": least, "ach_only": 1})
    assert raised(spark, [rule(4)], tx, seen) == {}
    [alert] = raised(spark, [rule(3)], tx, seen).values()
    assert alert["txn_ids"] == ["t3", "t4", "t5"] and alert["observed_value"]["n_new_out"] == 3.0


def test_what_moves_between_old_acquaintances_can_be_left_out(spark):
    """`boss` pays `a` every month, and `a` pays its rent to `house`: both were met long ago. What `x` sends and `y` gets is between new ones."""
    rule = R.Rule("R2", "2", {**R2.params, "new_pairs_only": 1}, "flow")
    old = [("t1", 20, "boss", "a", 2000), ("t2", 21, "a", "house", 1900)]
    seen = [("a", "boss", "IN", 2), ("a", "house", "OUT", 3), ("boss", "a", "OUT", 2), ("house", "a", "IN", 3)]
    assert raised(spark, [R2], old, seen) and raised(spark, [rule], old, seen) == {}
    new = [*old, ("t3", 20, "x", "a", 1000), ("t4", 21, "a", "y", 950)]
    seen += [("a", "x", "IN", 20), ("a", "y", "OUT", 21), ("x", "a", "OUT", 20), ("y", "a", "IN", 21)]
    found = raised(spark, [rule], new, seen)
    assert found["R2", "a", 21]["txn_ids"] == ["t3", "t4"]
    # who was paid by `a` before is no new payer: the two directions are one acquaintance
    assert raised(spark, [rule], new, [*seen, ("a", "x", "OUT", 1)]) == {}


R6, R7 = (R.Rule(rule_id, "1", {"window_days": 20, "min_new_counterparties": 3, "min_amount": 1000, "ach_only": 1}) for rule_id in ("R6", "R7"))


def slow(direction, days, amount=1000, kind="ACH", old=()):
    """`a` meets one new account on each of the days, and has known those of `old` since day 1. Returns the transfers and the first-seen pairs."""
    tx, seen = [], []
    for n, day in enumerate(days):
        frm, to = ("a", f"c{n}") if direction == "OUT" else (f"c{n}", "a")
        tx.append((f"t{n}", day, frm, to, amount, 8, kind))
        seen.append(("a", f"c{n}", direction, 1 if n in old else day))
    return tx, seen


@pytest.mark.parametrize("rule, direction", [(R6, "OUT"), (R7, "IN")])
def test_money_spread_or_gathered_over_weeks_is_one_alert_on_the_day_the_number_is_reached(spark, rule, direction):
    tx, seen = slow(direction, [3, 10, 18, 20])
    found = raised(spark, [rule], tx, seen)
    assert list(found) == [(rule.rule_id, "a", 18)]                                # not again on day 20, with a fourth
    alert = found[rule.rule_id, "a", 18]
    assert alert["txn_ids"] == ["t0", "t1", "t2"] and alert["observed_value"] == {"n_new": 3.0}
    assert raised(spark, [rule], tx, seen, first=18, last=18).keys() == found.keys() and raised(spark, [rule], tx, seen, first=19, last=31) == {}
    other = R7 if rule is R6 else R6
    assert raised(spark, [other], tx, seen) == {}                                  # the other direction, and each of the others met one account


@pytest.mark.parametrize("why, given", [
    ("one too few", slow("OUT", [3, 10])), ("not within the window", slow("OUT", [3, 10, 23])), ("too small", slow("OUT", [3, 10, 18], 999)),
    ("by cheque", slow("OUT", [3, 10, 18], kind="CHEQUE")), ("one of them met long ago", slow("OUT", [22, 24, 26], old=[1])),
    ("the same account three times", ([(f"t{n}", 3 + n, "a", "c", 1000, 8, "ACH") for n in range(3)], [("a", "c", "OUT", 3)])),
    ("they paid `a` before", ([(f"t{n}", 25, "a", f"c{n}", 1000, 8, "ACH") for n in range(3)], [("a", f"c{n}", way, day) for n in range(3) for way, day in (("IN", 2), ("OUT", 25))])),
])
def test_what_is_not_a_slow_spread(spark, why, given):
    assert raised(spark, [R6], *given) == {}, why


def test_a_steady_payer_is_not_raised_again_while_the_number_holds(spark):
    """On day 23 the one of day 3 leaves the window and another comes in: it was three the day before too. On day 50 it is three again, after a pause."""
    tx, seen = slow("OUT", [3, 10, 18, 23, 48, 49, 50])
    assert sorted(day for _, _, day in raised(spark, [R6], tx, seen, last=59)) == [dt.date(2025, 1, 18).day, dt.date(2025, 2, 19).day]
    for day, n in ((18, 1), (19, 0), (23, 0), (50, 1)):
        assert len(raised(spark, [R6], tx, seen, first=day, last=day)) == n, day              # a day alone says the same as the whole


def test_the_first_day_of_the_window_counts(spark):
    assert list(raised(spark, [R6], *slow("OUT", [3, 10, 22]))) == [("R6", "a", 22)]
    assert R.lookback_days([R6]) == 20 and R.lookback_days([R2]) == 1                         # a day more, for the window of the day before


def test_small_transfers_to_others_do_not_hide_the_large_ones(spark):
    tx, seen = slow("OUT", [3, 10, 18])
    tx += [(f"s{n}", 12, "a", f"small{n}", 5, 8, "ACH") for n in range(4)]
    assert raised(spark, [R6], tx, [*seen, *(("a", f"small{n}", "OUT", 12) for n in range(4))])["R6", "a", 18]["txn_ids"] == ["t0", "t1", "t2"]
