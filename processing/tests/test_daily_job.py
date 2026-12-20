"""The daily job end to end: silver tables are DataFrames handed to `read`, the written tables are collected by `write`."""
import datetime as dt
from decimal import Decimal

from pyspark.sql import functions as F

from aml_processing import daily_job

DAY = "2025-01-05"
D = dt.date(2025, 1, 5)
TRANSACTION = ("txn_id string, business_date date, txn_ts timestamp, from_account_key string, to_account_key string, is_cross_bank boolean, "
               "amount_base decimal(18,4)")
LABEL = "txn_id string, business_date date, is_sar boolean, typology string"


def tables(spark, source="amlgentex", accounts=("a", "b")):
    ts = lambda h: dt.datetime(2025, 1, 5, h)  # noqa: E731
    rows = [("t1", D, ts(9), "a", "b", False, Decimal("10")), ("t2", D, ts(10), "b", "a", False, Decimal("5")), ("t3", D, ts(11), None, "a", True, Decimal("1")),
            ("old", dt.date(2025, 1, 4), dt.datetime(2025, 1, 4, 9), "a", "b", False, Decimal("99"))]
    labels = [("t1", D, True, "fan_in"), ("t2", D, False, None), ("t3", D, False, None), ("old", dt.date(2025, 1, 4), True, "cycle")]
    prefix = f"{source}|s00|bank_a|" if source == "amlgentex" else "ibm|HI-Small|10|"
    transaction = spark.createDataFrame(rows, TRANSACTION)
    for column in ("from_account_key", "to_account_key"):
        transaction = transaction.withColumn(column, F.concat(F.lit(prefix), F.col(column)))  # a NULL end stays NULL
    return {f"aml_{source}.silver.transaction": transaction, f"aml_labels.{source}.txn_label": spark.createDataFrame(labels, LABEL),
            f"aml_{source}.silver.account": spark.createDataFrame([(prefix + a,) for a in accounts], "account_key string")}


def run_job(spark, source, tables_):
    written, recorded = {}, []
    code = daily_job.run(spark, source, DAY, "run-1", read=tables_.__getitem__, write=lambda df, table, d: written.__setitem__(table, df.collect()), record=recorded.append)
    return code, written, recorded


def test_a_day_fills_the_two_daily_tables_with_that_day_only(spark):
    code, written, _ = run_job(spark, "amlgentex", tables(spark))
    assert code == 0
    assert sorted(written) == ["aml_amlgentex.silver.account_edge_daily", "aml_labels.amlgentex.account_label_daily"]
    edges = written["aml_amlgentex.silver.account_edge_daily"]
    assert len(edges) == 2 and all(r["business_date"] == D and r["source_system"] == "AMLGENTEX" for r in edges)  # the day before is not read
    assert [(r["account_key"].split("|")[-1], r["n_sar_tx"], r["typologies"]) for r in written["aml_labels.amlgentex.account_label_daily"]] in (
        [("a", 1, ["fan_in"]), ("b", 1, ["fan_in"])], [("b", 1, ["fan_in"]), ("a", 1, ["fan_in"])])


def test_ibm_fills_the_same_tables_with_its_own_source_system(spark):
    code, written, _ = run_job(spark, "ibm", tables(spark, "ibm"))
    assert code == 0
    assert {r["source_system"] for rows in written.values() for r in rows} == {"IBM"}


def test_an_account_that_silver_does_not_know_closes_the_gate(spark):
    code, written, recorded = run_job(spark, "amlgentex", tables(spark, accounts=("a",)))
    assert code == 1 and written == {}
    assert recorded  # the failed check is recorded as not published
