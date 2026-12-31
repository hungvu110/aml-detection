"""The job of UC3 end to end: the tables are DataFrames handed to `read`, the alerts are collected by `write`."""
import datetime as dt
from decimal import Decimal

import pytest

from aml_processing import rules_job as J

TRANSACTION = "txn_id string, business_date date, from_account_key string, to_account_key string, amount_base decimal(18,4)"
SEEN = "account_key string, cpty_account_key string, direction string, first_date date"
JAN = dt.date(2025, 1, 31)
FEB = dt.date(2025, 2, 1)
ALERTS = "aml_amlgentex.gold.alert_raw"


def tables(spark, accounts="abx"):
    rows = [("t1", JAN, "x", "a", Decimal(1500)), ("t2", FEB, "a", "b", Decimal(1500))]      # over the end of the month
    names = J.tables("amlgentex")
    return {names["transaction"]: spark.createDataFrame(rows, TRANSACTION), names["account_counterparty"]: spark.createDataFrame([], SEEN),
            names["account"]: spark.createDataFrame([(a,) for a in accounts], "account_key string")}


def run_job(spark, when, tables_):
    written, recorded, asked = {}, [], []

    def read(name):
        asked.append(name)
        return tables_[name]

    code = J.run(spark, "amlgentex", when, "run-1", read=read, write=lambda df, table, day: written.__setitem__(table, df.collect()), record=recorded.append)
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
    code, written, _, _ = run_job(spark, "2025-02", {**tables(spark), J.tables("amlgentex")["transaction"]: spark.createDataFrame(rows, TRANSACTION)})
    assert code == 0
    assert [(a["rule_id"], a["rule_version"], a["is_shadow"], a["txn_ids"]) for a in written[ALERTS]] == [("R2", "2", False, ["t1", "t2"])]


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


def test_a_period_is_a_month_or_a_day():
    assert J.period("2025-02") == (FEB, dt.date(2025, 2, 28))
    assert J.period("2025-02-01") == (FEB, FEB)
    with pytest.raises(ValueError):
        J.period("2025")
    with pytest.raises(SystemExit):
        J.tables("ibm")


def test_only_the_alerts_of_the_rules_in_the_period_are_replaced(spark):
    schema, table = "alert_id string, business_date date, detector string", "default.alert_raw_replace_test"
    spark.createDataFrame([("old", FEB, "RULE"), ("january", JAN, "RULE"), ("graph", FEB, "GRAPH")], schema).write.format("delta").saveAsTable(table)
    J.replace_alerts(FEB, dt.date(2025, 2, 28))(spark.createDataFrame([("new", FEB, "RULE")], schema), table, "2025-02-28")
    assert {r["alert_id"] for r in spark.table(table).collect()} == {"new", "january", "graph"}
    J.replace_alerts(FEB, FEB)(spark.createDataFrame([], schema), table, "2025-02-01")        # no alert any more
    assert {r["alert_id"] for r in spark.table(table).collect()} == {"january", "graph"}
