"""The features job end to end: silver and features tables are DataFrames handed to `read`, the written tables are collected by `write`."""
import datetime as dt
from decimal import Decimal

from pyspark.sql import functions as F

from aml_processing import features_job
from aml_processing.silver_daily import account_edge_daily

DAY = "2025-01-05"
D = dt.date(2025, 1, 5)
TRANSACTION = ("txn_id string, business_date date, txn_ts timestamp, from_account_key string, to_account_key string, is_cross_bank boolean, "
               "amount_base decimal(18,4), payment_type string")


def tables(spark, source="amlgentex", accounts=("a", "b")):
    prefix = f"{source}|s00|bank_a|" if source == "amlgentex" else "ibm|HI-Small|10|"
    rows = [("t1", D, dt.datetime(2025, 1, 5, 9), "a", "b", False, Decimal("10"), "TRANSFER"),
            ("t2", D, dt.datetime(2025, 1, 5, 10), None, "a", True, Decimal("3"), "CASH"),
            ("old", dt.date(2025, 1, 4), dt.datetime(2025, 1, 4, 9), "b", "a", False, Decimal("99"), "TRANSFER")]
    transaction = spark.createDataFrame(rows, TRANSACTION)
    for column in ("from_account_key", "to_account_key"):
        transaction = transaction.withColumn(column, F.concat(F.lit(prefix), F.col(column)))  # a NULL end stays NULL
    state = features_job.empty_state(spark)
    return {f"aml_{source}.silver.transaction": transaction, f"aml_{source}.silver.account_edge_daily": account_edge_daily(transaction),
            f"aml_{source}.features.account_counterparty": state,
            f"aml_{source}.silver.account": spark.createDataFrame([(prefix + a,) for a in accounts], "account_key string")}


def run_job(spark, source, tables_):
    written, recorded, asked = {}, [], []

    def read(name):
        asked.append(name)
        return tables_[name]

    code = features_job.run(spark, source, DAY, "run-1", read=read, write=lambda df, table, d: written.__setitem__(table, df.collect()), record=recorded.append)
    return code, written, recorded, asked


def test_a_day_fills_the_daily_totals_and_the_counterparty_state(spark):
    code, written, recorded, _ = run_job(spark, "amlgentex", tables(spark))
    assert code == 0
    assert list(written) == ["aml_amlgentex.features.account_daily_agg", "aml_amlgentex.features.account_counterparty"]  # the state after the day
    agg = {r["account_key"].split("|")[-1]: r for r in written["aml_amlgentex.features.account_daily_agg"]}
    assert set(agg) == {"a", "b"} and all(r["business_date"] == D and r["source_system"] == "AMLGENTEX" for r in agg.values())  # not the day before
    a = agg["a"]  # sent t1 to b (a new counterparty), received t2 from outside the system (no counterparty)
    assert (a["n_in"], a["amt_in"], a["n_out"], a["amt_out"], a["n_cpty_in"], a["n_cpty_out"], a["n_new_cpty_out"]) == (1, Decimal("3"), 1, Decimal("10"), 0, 1, 1)
    state = written["aml_amlgentex.features.account_counterparty"]
    assert {(r["account_key"].split("|")[-1], r["direction"]) for r in state} == {("a", "OUT"), ("b", "IN")}
    assert len(recorded) == 2 and all(row[-2] is True for rows in recorded for row in rows)


def test_ibm_writes_its_own_tables(spark):
    code, written, _, _ = run_job(spark, "ibm", tables(spark, "ibm"))
    assert code == 0
    assert sorted(written) == ["aml_ibm.features.account_counterparty", "aml_ibm.features.account_daily_agg"]
    assert {r["source_system"] for rows in written.values() for r in rows} == {"IBM"}


def test_the_job_never_reads_the_labels(spark):
    _, _, _, asked = run_job(spark, "amlgentex", tables(spark))
    assert asked and not any(name.startswith("aml_labels.") for name in asked)


def test_an_account_that_silver_does_not_know_closes_the_gate(spark):
    code, written, recorded, _ = run_job(spark, "amlgentex", tables(spark, accounts=("a",)))
    assert code == 1 and written == {}
    assert recorded


def test_merge_state_inserts_new_pairs_and_updates_known_ones(spark):
    table = "default.features_state_merge_test"
    state = features_job.empty_state(spark)
    columns = state.columns
    first = spark.createDataFrame([("x", "y", "OUT", dt.date(2025, 1, 1), dt.date(2025, 1, 1), 1, Decimal("1"))], state.schema)
    first.write.format("delta").saveAsTable(table)
    updates = spark.createDataFrame([("x", "y", "OUT", dt.date(2025, 1, 1), D, 3, Decimal("6")), ("x", "z", "IN", D, D, 1, Decimal("2"))], state.schema)
    features_job.merge_state(updates, table)
    rows = {(r["cpty_account_key"], r["direction"]): tuple(r[c] for c in columns[3:]) for r in spark.table(table).collect()}
    assert rows == {("y", "OUT"): (dt.date(2025, 1, 1), D, 3, Decimal("6")), ("z", "IN"): (D, D, 1, Decimal("2"))}
