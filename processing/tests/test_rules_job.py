"""The job of UC3 end to end: the tables are DataFrames handed to `read`, the alerts are collected by `write`."""
import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import pytest

from aml_processing import rules_job as J

TRANSACTION = ("txn_id string, business_date date, from_account_key string, to_account_key string, amount_base decimal(18,4), txn_ts timestamp, source_partition string, "
               "from_bank string, to_bank string, payment_type string")
SEEN = "account_key string, cpty_account_key string, direction string, first_date date"
RISK = "account_key string, business_date date, risk_score double, risk_tier string"
JAN = dt.date(2025, 1, 31)
FEB = dt.date(2025, 2, 1)
ALERTS = "aml_amlgentex.gold.alert_raw"


def tiers(spark, tier="LOW", first=dt.date(2025, 1, 1), last=dt.date(2025, 2, 28), without=()):
    days = [first + dt.timedelta(days=n) for n in range((last - first).days + 1)]
    return spark.createDataFrame([("a", day, 65.0 if tier == "HIGH" else 0.0, tier) for day in days if day not in without], RISK)


def transfers(spark, rows, kind="TRANSFER"):
    """(id, day, from, to, amount); the bank of an account has the name of the account."""
    return spark.createDataFrame([(i, day, frm, to, amount, dt.datetime.combine(day, dt.time()), "p", frm, to, kind) for i, day, frm, to, amount in rows], TRANSACTION)


def tables(spark, accounts="abx"):
    rows = [("t1", JAN, "x", "a", Decimal(1500)), ("t2", FEB, "a", "b", Decimal(1500))]      # over the end of the month
    names = J.tables("amlgentex")
    return {names["transaction"]: transfers(spark, rows), names["account_counterparty"]: spark.createDataFrame([], SEEN),
            names["account"]: spark.createDataFrame([(a,) for a in accounts], "account_key string"), names["customer_risk_daily"]: tiers(spark)}


def run_job(spark, when, tables_, source="amlgentex"):
    written, recorded, asked = {}, [], []

    def read(name):
        asked.append(name)
        return tables_[name]

    code = J.run(spark, source, when, "run-1", read=read, write=lambda df, table, day: written.__setitem__(table, df.collect()), record=recorded.append)
    return code, written, recorded, asked


def test_a_month_writes_its_alerts_with_the_control_columns(spark):
    code, written, recorded, _ = run_job(spark, "2025-02", tables(spark))
    assert code == 0
    [alert] = written[ALERTS]
    assert (alert["account_key"], alert["business_date"], alert["txn_ids"]) == ("a", FEB, ["t1", "t2"])       # the window reaches into January
    assert (alert["source_system"], alert["run_id"], alert["schema_version"]) == ("AMLGENTEX", "run-1", "1.0.0")
    [results] = recorded
    assert all(row[-2] is True for row in results)


def test_the_first_day_of_a_month_sees_all_the_days_that_the_longest_window_needs(spark):
    rows = [("t1", dt.date(2025, 1, 28), "x", "a", Decimal(2500)), ("t2", FEB, "a", "b", Decimal(2500))]             # 5 days, with both ends
    code, written, _, _ = run_job(spark, "2025-02", {**tables(spark), J.tables("amlgentex")["transaction"]: transfers(spark, rows)})
    assert code == 0
    assert [(a["rule_id"], a["rule_version"], a["is_shadow"], a["txn_ids"]) for a in written[ALERTS]] == [("R2", "2", False, ["t1", "t2"])]


def test_the_first_day_of_a_month_knows_the_tier_of_the_last_day_of_the_month_before(spark):
    names = J.tables("amlgentex")
    small = [("t1", FEB, "x", "a", Decimal(1450)), ("t2", FEB, "a", "b", Decimal(1450))]       # R2 wants 2000, R5_R2 1400
    given = {**tables(spark), names["transaction"]: transfers(spark, small)}
    code, written, _, _ = run_job(spark, "2025-02", {**given, names["customer_risk_daily"]: tiers(spark, "HIGH", last=JAN).union(tiers(spark, first=FEB))})
    assert code == 0 and ("R5_R2", False) in {(a["rule_id"], a["is_shadow"]) for a in written[ALERTS]}
    code, written, _, _ = run_job(spark, "2025-02", given)
    assert code == 0 and "R5_R2" not in {a["rule_id"] for a in written[ALERTS]}


def test_a_day_without_tiers_stops_the_job_instead_of_finding_nobody_of_high_risk(spark):
    names = J.tables("amlgentex")
    for without in (JAN, dt.date(2025, 2, 14)):
        code, written, recorded, _ = run_job(spark, "2025-02", {**tables(spark), names["customer_risk_daily"]: tiers(spark, without=(without,))})
        assert code == 1 and written == {} and recorded == []


def test_the_very_first_day_has_no_tier_before_it(spark):
    """The history begins where silver begins, not where the tiers do: a month before that was never scored is a hole."""
    names = J.tables("amlgentex")
    given = {**tables(spark), names["customer_risk_daily"]: tiers(spark, first=FEB)}
    assert run_job(spark, "2025-02", given)[0] == 1                   # there is a transaction of January
    begins = transfers(spark, [("t2", FEB, "a", "b", Decimal(1500))])
    assert run_job(spark, "2025-02", {**given, names["transaction"]: begins})[0] == 0


def test_a_month_without_an_alert_writes_an_empty_answer_and_passes(spark):
    code, written, _, _ = run_job(spark, "2025-01", tables(spark))
    assert code == 0 and written == {ALERTS: []}


def test_a_month_without_a_transaction_fails_instead_of_looking_quiet(spark):
    for when in ("2025-06", "2025-02-02"):          # on 2 February the window still reaches the transaction of the 1st
        code, written, recorded, _ = run_job(spark, when, tables(spark))
        assert code == 1 and written == {} and recorded == []


def test_an_account_that_silver_does_not_know_closes_the_gate(spark):
    code, written, recorded, _ = run_job(spark, "2025-02", tables(spark, accounts="bx"))
    assert code == 1 and written == {} and recorded


def test_the_job_never_reads_a_label_nor_the_names(spark):
    _, _, _, asked = run_job(spark, "2025-02", tables(spark))
    assert asked and not [name for name in asked if name.startswith("aml_labels.") or name.endswith("account_ext")]


def ibm_tables(spark):
    """On 1 February `a` passes on the 6 million of 5 January, and `b` sends it to a crypto exchange. All by ACH."""
    names, much = J.tables("ibm"), Decimal(6000000)
    rows = [("t1", dt.date(2025, 1, 5), "x", "a", much), ("t2", FEB, "a", "b", much), ("t3", FEB, "b", "coin", much)]
    return {names["transaction"]: transfers(spark, rows, "ACH"), names["account_counterparty"]: spark.createDataFrame([("x", "a", "OUT", JAN)], SEEN),
            names["account"]: spark.createDataFrame([(a,) for a in ("a", "b", "x", "coin")], "account_key string"),
            names["bank"]: spark.createDataFrame([("p", b, "CRYPTO_EXCHANGE" if b == "coin" else "BANK") for b in ("a", "b", "x", "coin")],
                                                 "variant string, bank_id string, bank_category string")}


def test_a_day_of_ibm_has_its_own_rules_and_asks_for_no_risk_tier(spark):
    assert "customer_risk_daily" not in J.tables("ibm")                     # there is no such table to read
    code, written, _, asked = run_job(spark, "2025-02-01", ibm_tables(spark), "ibm")
    assert code == 0
    found = written["aml_ibm.gold.alert_raw"]
    assert {(a["rule_id"], a["account_key"]) for a in found} == {("R2", "a"), ("R2", "b"), ("R4", "b")}
    assert {(a["source_system"], a["business_date"]) for a in found} == {("IBM", FEB)}
    assert not [name for name in asked if name.startswith("aml_labels.") or name.endswith("account_ext")]


def test_money_spread_over_weeks_is_an_alert_of_ibm(spark):
    """`a` pays three new accounts 5 000 each, on 10 and 20 January and on 1 February."""
    names, days = J.tables("ibm"), [dt.date(2025, 1, 10), dt.date(2025, 1, 20), FEB]
    rows = [(f"s{n}", day, "a", to, Decimal(5000)) for n, (day, to) in enumerate(zip(days, ("b", "x", "coin")))]
    seen = spark.createDataFrame([("a", to, "OUT", day) for day, to in zip(days, ("b", "x", "coin"))], SEEN)
    code, written, _, _ = run_job(spark, "2025-02-01", {**ibm_tables(spark), names["transaction"]: transfers(spark, rows, "ACH"), names["account_counterparty"]: seen}, "ibm")
    [alert] = written["aml_ibm.gold.alert_raw"]
    assert code == 0 and (alert["rule_id"], alert["rule_version"], alert["account_key"], alert["txn_ids"]) == ("R6", "1", "a", ["s0", "s1", "s2"])


def test_of_the_days_far_back_only_ach_is_read(spark, monkeypatch):
    """The rules for ACH look back 34 days, and R1, which looks at cash, one. So the cash of yesterday is read, and a cheque of 5 January is not."""
    names, given, seen = J.tables("ibm"), ibm_tables(spark), []
    cash = transfers(spark, [("m1", JAN, "x", "b", Decimal(9000)), ("m2", JAN, "coin", "b", Decimal(9000)), ("m3", FEB, "x", "b", Decimal(9000))], "CASH")
    cheque = transfers(spark, [("far", dt.date(2025, 1, 5), "a", "b", Decimal(1)), ("near", JAN, "a", "b", Decimal(1)), ("before", dt.date(2025, 1, 30), "a", "b", Decimal(1))], "CHEQUE")
    real = J.R.alerts
    monkeypatch.setattr(J.R, "alerts", lambda transaction, *args: seen.extend(r["txn_id"] for r in transaction.collect()) or real(transaction, *args))
    _, written, _, _ = run_job(spark, "2025-02-01", {**given, names["transaction"]: given[names["transaction"]].unionByName(cash).unionByName(cheque)}, "ibm")
    assert set(seen) == {"t1", "t2", "t3", "m1", "m2", "m3", "near"}
    assert {(a["rule_id"], a["account_key"]): a["txn_ids"] for a in written["aml_ibm.gold.alert_raw"]}["R1", "b"] == ["m1", "m2", "m3"]


@pytest.mark.parametrize("source", ["amlgentex", "ibm"])
def test_every_table_of_the_job_is_one_that_schema_apply_makes(source):
    tables_made = json.loads((Path(__file__).resolve().parents[2] / "dags/aml_common/generated/tables.json").read_text())
    assert set(J.tables(source).values()) <= {f"{t['catalog']}.{t['schema']}.{t['name']}" for t in tables_made}


def test_ibm_without_its_banks_fails_instead_of_finding_no_crypto_exchange(spark):
    names = J.tables("ibm")
    empty = spark.createDataFrame([], "variant string, bank_id string, bank_category string")
    code, written, recorded, _ = run_job(spark, "2025-02-01", {**ibm_tables(spark), names["bank"]: empty}, "ibm")
    assert code == 1 and written == {} and recorded == []


def test_a_period_is_a_month_or_a_day():
    assert J.period("2025-02") == (FEB, dt.date(2025, 2, 28))
    assert J.period("2025-02-01") == (FEB, FEB)
    with pytest.raises(ValueError):
        J.period("2025")
    with pytest.raises(SystemExit):
        J.tables("opensanctions")


def test_only_the_alerts_of_the_rules_in_the_period_are_replaced(spark):
    schema, table = "alert_id string, business_date date, detector string", "default.alert_raw_replace_test"
    spark.createDataFrame([("old", FEB, "RULE"), ("january", JAN, "RULE"), ("graph", FEB, "GRAPH")], schema).write.format("delta").saveAsTable(table)
    J.replace_alerts(FEB, dt.date(2025, 2, 28))(spark.createDataFrame([("new", FEB, "RULE")], schema), table, "2025-02-28")
    assert {r["alert_id"] for r in spark.table(table).collect()} == {"new", "january", "graph"}
    J.replace_alerts(FEB, FEB)(spark.createDataFrame([], schema), table, "2025-02-01")        # no alert any more
    assert {r["alert_id"] for r in spark.table(table).collect()} == {"january", "graph"}
