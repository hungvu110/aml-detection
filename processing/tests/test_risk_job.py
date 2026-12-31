"""The job of UC1 end to end: the tables are DataFrames handed to `read`, the scores are collected by `write`."""
import datetime as dt
from decimal import Decimal

import pytest

from aml_processing import risk_job as J

PROFILE = "account_key string, age int, salary decimal(18,4), init_balance decimal(18,4)"
EDGE = "src_account_key string, dst_account_key string, business_date date, amount_base_sum decimal(18,4)"
TRANSACTION = "business_date date, from_account_key string, to_account_key string"
SCORES = "aml_amlgentex.gold.customer_risk_daily"
JAN, FEB = dt.date(2025, 1, 31), dt.date(2025, 2, 1)


def tables(spark, accounts="ab", without=(), no_transaction=(), only_salaries=()):
    names = J.tables("amlgentex")
    people = [("a", 20, Decimal(5000), Decimal(90000)), ("b", 40, Decimal(30000), Decimal(30000))]
    days = [dt.date(2025, 1, 20) + dt.timedelta(days=n) for n in range(40)]                                    # silver begins on 20 January
    edges = [("a", f"p{n}", JAN, Decimal(100)) for n in range(8)] + [("x", "y", day, Decimal(1)) for day in days if day not in without]
    transactions = [(day, None if day in only_salaries else "x", "y") for day in days if day not in no_transaction]
    return {names["account_profile"]: spark.createDataFrame(people, PROFILE), names["account_edge_daily"]: spark.createDataFrame(edges, EDGE),
            names["account"]: spark.createDataFrame([(a,) for a in accounts], "account_key string"), names["transaction"]: spark.createDataFrame(transactions, TRANSACTION)}


def run_job(spark, when, tables_):
    written, recorded, asked = {}, [], []

    def read(name):
        asked.append(name)
        return tables_[name]

    code = J.run(spark, "amlgentex", when, "run-1", read=read, write=lambda df, table, day: written.__setitem__(table, df.collect()), record=recorded.append)
    return code, written, recorded, asked


def test_a_month_has_every_customer_on_every_day_and_its_window_reaches_back(spark):
    code, written, recorded, asked = run_job(spark, "2025-02", tables(spark))
    assert code == 0 and len(written[SCORES]) == 2 * 28
    rows = {(r["account_key"], r["business_date"]): r for r in written[SCORES]}
    assert rows["a", FEB]["score_behavior"] == 15                     # the eight counterparties of 31 January
    assert (rows["a", FEB]["risk_score"], rows["a", FEB]["risk_tier"], rows["b", FEB]["risk_tier"]) == (55, "MEDIUM", "LOW")
    assert (rows["a", FEB]["source_system"], rows["a", FEB]["run_id"], rows["a", FEB]["schema_version"]) == ("AMLGENTEX", "run-1", "1.0.0")
    assert all(row[-2] is True for row in recorded[0])
    assert not [name for name in asked if name.startswith("aml_labels.") or name.endswith("account_ext")]


def test_a_day_that_is_not_loaded_fails_instead_of_making_everybody_look_harmless(spark):
    inside, before, end = (dt.date(2025, 2, 14),), (dt.date(2025, 1, 25),), (dt.date(2025, 2, 28),)
    for given in ({"without": inside}, {"without": before}, {"without": end, "no_transaction": end}):
        code, written, recorded, _ = run_job(spark, "2025-02", tables(spark, **given))
        assert code == 1 and written == {} and recorded == [], given


def test_a_day_when_no_account_paid_another_is_a_day_like_any_other(spark):
    """31 December 2025 in AMLGentex: salaries and shopping only."""
    end = (dt.date(2025, 2, 28),)
    code, written, _, _ = run_job(spark, "2025-02", tables(spark, without=end, only_salaries=end))
    assert code == 0 and len(written[SCORES]) == 2 * 28


def test_a_customer_that_silver_does_not_know_closes_the_gate(spark):
    code, written, recorded, _ = run_job(spark, "2025-02-03", tables(spark, accounts="a"))
    assert code == 1 and written == {} and recorded


def test_there_is_no_scorecard_for_ibm():
    with pytest.raises(SystemExit):
        J.tables("ibm")


def test_only_the_days_of_the_period_are_replaced(spark):
    schema, table = "account_key string, business_date date", "default.customer_risk_replace_test"
    spark.createDataFrame([("old", FEB), ("january", JAN)], schema).write.format("delta").saveAsTable(table)
    J.replace_scores(FEB, dt.date(2025, 2, 28))(spark.createDataFrame([("new", FEB)], schema), table, "2025-02-28")
    assert {r["account_key"] for r in spark.table(table).collect()} == {"new", "january"}
