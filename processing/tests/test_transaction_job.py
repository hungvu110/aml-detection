"""The job end to end: bronze and silver tables are DataFrames handed to `read`, the written tables are collected by `write`."""
import datetime as dt

import pytest

from aml_processing import transaction_job
from frames import PATTERNS, TRANS, TX, as_ts, ibm_pattern, ibm_row, tx

DAY = "2025-01-05"
IBM_DAY = "2022-09-01"


def amlgentex_tables(spark, rows=None, accounts=(1, 2)):
    tx_log = spark.createDataFrame(rows or [tx(), tx(orig=-2, bank_o="source"), tx(sar=1, pattern=6, model=4), tx(type="INITALBALANCE", orig=-2, bank_o="source")], TX)
    models = spark.createDataFrame([("s00", 1, "fan_in", 1, True)], "shard_id string, model_id bigint, type string, account_id bigint, is_main boolean")
    normal = spark.createDataFrame([("s00", i) for i in range(1, 6)], "shard_id string, model_id bigint")  # five normal models: the case with model id 1 is pattern 6
    account = spark.createDataFrame([(f"amlgentex|s00|bank_a|{a}",) for a in accounts], "account_key string")
    return {"aml_amlgentex.bronze.tx_log": tx_log, "aml_amlgentex.bronze.alert_models": models, "aml_amlgentex.bronze.normal_models": normal, "aml_amlgentex.silver.account": account}


def ibm_tables(spark, rows=None):
    listed = ibm_row(label=1, account="L")
    lines = rows or [ibm_row(account="C"), listed, ibm_row(account="T", label=1)]
    patterns = as_ts(spark.createDataFrame([ibm_pattern(listed, attempt=7, kind="SCATTER-GATHER")], PATTERNS))
    accounts = {f"ibm|HI-Small|{b}|{a}" for b, a in [("10", "C"), ("10", "L"), ("10", "T")]} | {"ibm|HI-Small|220|B"}
    return {"aml_ibm.bronze.trans": as_ts(spark.createDataFrame(lines, TRANS)), "aml_ibm.bronze.patterns": patterns,
            "aml_ibm.silver.account": spark.createDataFrame([(k,) for k in accounts], "account_key string")}


def run_job(spark, source, day, tables, variants=None, existing=lambda *a: set()):
    written, recorded = {}, []
    code = transaction_job.run(spark, source, day, "run-1", variants, read=tables.__getitem__, write=lambda df, table, d: written.__setitem__(table, df.collect()),
                               record=recorded.append, existing=existing)
    return code, written, recorded


def test_an_amlgentex_day_fills_the_three_tables(spark):
    code, written, recorded = run_job(spark, "amlgentex", DAY, amlgentex_tables(spark))
    assert code == 0
    assert sorted(written) == ["aml_amlgentex.silver.transaction", "aml_amlgentex.silver.transaction_ext", "aml_labels.amlgentex.txn_label"]
    assert all(len(rows) == 4 for rows in written.values())
    ids = {name: {r["txn_id"] for r in rows} for name, rows in written.items()}
    assert len(set.union(*ids.values())) == 4 and len({frozenset(v) for v in ids.values()}) == 1  # the three tables agree on which row is which
    assert {r["source_system"] for rows in written.values() for r in rows} == {"AMLGENTEX"}
    assert sum(r["is_sar"] for r in written["aml_labels.amlgentex.txn_label"]) == 1
    assert len(recorded) == 3 and all(row[-2] is True for rows in recorded for row in rows)


def test_silver_transaction_is_written_in_the_order_of_the_sending_account(spark):
    # 30 accounts in a scrambled order, one minute apart: the txn_id window sorts by time first, so only the file order can sort them by account
    senders = [f"A{(i * 7) % 30:02d}" for i in range(30)]
    tables = ibm_tables(spark, [ibm_row(account=a, ts=f"2022-09-01 00:{i:02d}:00") for i, a in enumerate(senders)])
    keys = [(f"ibm|HI-Small|10|{a}",) for a in senders] + [("ibm|HI-Small|220|B",)]
    tables["aml_ibm.silver.account"] = spark.createDataFrame(keys, "account_key string")
    code, written, _ = run_job(spark, "ibm", IBM_DAY, tables, ["HI-Small"])
    assert code == 0
    written_keys = [r["from_account_key"] for r in written["aml_ibm.silver.transaction"]]
    assert written_keys == sorted(f"ibm|HI-Small|10|{a}" for a in senders)


def test_a_transaction_of_an_account_that_does_not_exist_closes_the_gate(spark):
    code, written, recorded = run_job(spark, "amlgentex", DAY, amlgentex_tables(spark, accounts=(1,)))  # account 2 is missing
    assert code == 1 and written == {}
    failed = {row[3] for rows in recorded for row in rows if row[10] is False}
    assert "account_keys_exist" in failed and all(row[-2] is False for rows in recorded for row in rows)


def test_an_amount_in_a_currency_without_a_rate_closes_the_gate(spark):
    rows = [ibm_row(account="C", pc="Doubloon", rc="Doubloon")]
    code, written, recorded = run_job(spark, "ibm", IBM_DAY, ibm_tables(spark, rows), ["HI-Small"])
    assert code == 1 and written == {}
    assert "required_amount_base" in {row[3] for rs in recorded for row in rs if row[10] is False}


def test_an_ibm_day_fills_the_three_tables_with_the_cases(spark):
    code, written, _ = run_job(spark, "ibm", IBM_DAY, ibm_tables(spark), ["HI-Small"])
    assert code == 0 and sorted(written) == ["aml_ibm.silver.transaction", "aml_ibm.silver.transaction_ext", "aml_labels.ibm.txn_label"]
    labels = written["aml_labels.ibm.txn_label"]
    assert sorted((r["is_sar"], r["typology"]) for r in labels) == [(False, None), (True, "UNKNOWN"), (True, "scatter_gather")]
    assert {r["source_system"] for rows in written.values() for r in rows} == {"IBM"}


def test_a_run_that_would_erase_a_variant_it_does_not_name_writes_nothing(spark):
    with pytest.raises(SystemExit):
        run_job(spark, "ibm", IBM_DAY, ibm_tables(spark), ["HI-Small"], existing=lambda *a: {"HI-Small", "HI-Large"})


def test_ibm_needs_its_variants_and_amlgentex_does_not_take_them(spark):
    with pytest.raises(SystemExit):
        run_job(spark, "ibm", IBM_DAY, ibm_tables(spark), None)
    with pytest.raises(SystemExit):
        run_job(spark, "amlgentex", DAY, amlgentex_tables(spark), ["HI-Small"])


def test_a_day_with_no_lines_writes_empty_tables_and_passes(spark):
    code, written, _ = run_job(spark, "amlgentex", "2030-01-01", amlgentex_tables(spark))
    assert code == 0 and all(rows == [] for rows in written.values())


def test_replace_day_replaces_only_its_day(spark):
    spark.createDataFrame([("a", dt.date(2025, 1, 5), "x"), ("b", dt.date(2025, 1, 6), "x")], "k string, business_date date, source_system string").write.format("delta").saveAsTable("default.silver_day_test")
    transaction_job.replace_day(spark.createDataFrame([("c", dt.date(2025, 1, 5), "x"), ("d", dt.date(2025, 1, 5), "x")], "k string, business_date date, source_system string"),
                                "default.silver_day_test", "2025-01-05")
    assert sorted(r["k"] for r in spark.table("default.silver_day_test").collect()) == ["b", "c", "d"]


def test_replace_day_writes_a_small_day_as_one_file(spark):
    """The jobs persist their frames and run with 4 shuffle partitions, so an AMLGentex day of a few hundred KB came out as 4 files of 50 KB."""
    spark.sql("DROP TABLE IF EXISTS default.silver_small_day_test")
    schema = "k string, business_date date, source_system string"
    spark.createDataFrame([], schema).write.format("delta").partitionBy("business_date").saveAsTable("default.silver_small_day_test")
    day = spark.createDataFrame([(f"r{i}", dt.date(2025, 1, 5), "x") for i in range(40)], schema).repartition(4)
    transaction_job.replace_day(day, "default.silver_small_day_test", "2025-01-05")
    assert spark.sql("DESCRIBE DETAIL default.silver_small_day_test").first()["numFiles"] == 1
    assert spark.table("default.silver_small_day_test").count() == 40


def test_replace_day_keeps_the_rows_of_an_account_together_when_it_merges_partitions(spark):
    """Merging 4 sorted partitions into one file would leave 4 sorted runs; the transaction table is sorted again inside the file."""
    spark.sql("DROP TABLE IF EXISTS default.transaction")
    schema = "from_account_key string, business_date date, source_system string"
    spark.createDataFrame([], schema).write.format("delta").partitionBy("business_date").saveAsTable("default.transaction")
    keys = [f"ibm|A{(i * 7) % 30:02d}" for i in range(30)]
    day = transaction_job.in_file_order(spark.createDataFrame([(k, dt.date(2025, 1, 5), "IBM") for k in keys], schema).repartition(4), "transaction")
    transaction_job.replace_day(day, "default.transaction", "2025-01-05")
    assert [r["from_account_key"] for r in spark.table("default.transaction").collect()] == sorted(keys)
