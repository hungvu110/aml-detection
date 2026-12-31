"""The jobs of UC6 end to end: the tables are DataFrames handed to `read`, what they write is collected by `write`."""
import datetime as dt

import pytest
from pyspark.sql import functions as F

from aml_processing import measure as M, measure_job as J

from test_measure import BOTH, HITS, TRUTH, day, frames

S0 = dt.date(2026, 12, 10)
SCREENED = dt.date(2025, 1, 1)


def rules(spark, first=BOTH[0], last=BOTH[1], change=None):
    alerts, labels, bad_days, active, cases, normal = frames(spark)
    names = J.rule_tables("amlgentex")
    given = {"alert_raw": alerts, "txn_label": labels, "account_label_daily": bad_days, "account_daily_agg": active, "laundering_pattern": cases, "normal_pattern": normal}
    given = {names[name]: frame for name, frame in {**given, **(change(given) if change else {})}.items()}
    written, recorded = {}, []
    code = J.run_rules(spark, "amlgentex", str(first), str(last), "run-1", read=given.__getitem__, write=lambda df, table, _: written.__setitem__(table, df.collect()),
                       record=recorded.append)
    return code, written, recorded


def test_the_three_tables_are_written_and_pass_their_contracts(spark, capsys):
    code, written, recorded = rules(spark)
    assert code == 0 and [t.rsplit(".", 1)[1] for t in written] == list(J.RULE_TABLES)
    assert len(recorded) == 3 and all(row[-2] is True for rows in recorded for row in rows)
    performance = written["aml_amlgentex.gold.rule_performance"]
    assert len(performance) == 36 and {(r["source_system"], r["run_id"], r["schema_version"]) for r in performance} == {("AMLGENTEX", "run-1", "1.0.0")}


def test_no_account_no_transaction_and_no_case_is_in_what_is_written(spark):
    _, written, _ = rules(spark)
    text = {str(value) for rows in written.values() for row in rows for value in row}
    assert not text & {*"xyzwqp", "s1", "s2", "s3", "n1", "n2", "c1", "c2", "c3", "a1", "a2"}


def across_the_month(given):
    """A cycle that begins on 20 January (s4, of the case c3) and closes on 4 February (s3)."""
    late = given["alert_raw"].where("alert_id = 'a4'").withColumn("alert_id", F.lit("a6")).withColumn("rule_id", F.lit("CYCLE")).withColumn("txn_ids", F.expr("array('s3', 's4')"))
    return {"alert_raw": given["alert_raw"].unionByName(late)}


def test_a_month_has_the_same_numbers_whatever_range_it_is_measured_in(spark):
    def january(last):
        code, written, _ = rules(spark, BOTH[0], last, across_the_month)
        assert code == 0
        return {table: sorted(str({k: v for k, v in r.asDict().items() if k != "loaded_at"}) for r in rows if r["period_end"] == day(31)) for table, rows in written.items()}

    alone, with_february = january(day(31)), january(BOTH[1])
    assert alone == with_february
    [fan_in] = [r for r in alone["aml_amlgentex.gold.typology_coverage"] if "'fan_in'" in r]
    assert "'n_detected': 1" in fan_in and "'CYCLE': 1" in fan_in          # found by an alert of February


def without(name, condition="false"):
    return lambda given: {name: given[name].where(condition)}


@pytest.mark.parametrize("first, last, change", [
    (dt.date(2025, 5, 1), dt.date(2025, 5, 31), None),                     # no alert
    (*BOTH, without("txn_label", "txn_id <> 'n2'")),                       # an alert on a transaction without a label
    (*BOTH, without("account_label_daily")), (*BOTH, without("account_label_daily", "business_date <> '2025-01-06'")),      # none, and one day short
    (*BOTH, without("account_daily_agg")), (*BOTH, without("laundering_pattern")), (*BOTH, without("normal_pattern")),
])
def test_what_cannot_be_measured_is_not_written(spark, first, last, change):
    code, written, recorded = rules(spark, first, last, change)
    assert (code, written, recorded) == (1, {}, [])


def test_measuring_a_range_again_replaces_its_periods_and_leaves_the_others(spark):
    schema = "rule_id string, period_start date, period_end date"
    spark.sql("CREATE DATABASE IF NOT EXISTS measure_test")
    old = [("jan", day(1), day(31)), ("both", *BOTH), ("march", dt.date(2025, 3, 1), dt.date(2025, 3, 31))]
    spark.createDataFrame(old, schema).write.format("delta").saveAsTable("measure_test.t")
    J.replace_periods(*BOTH)(spark.createDataFrame([("new", *BOTH)], schema), "measure_test.t", "")
    assert {r["rule_id"] for r in spark.table("measure_test.t").collect()} == {"new", "march"}


def screening(spark, change=None, source="ibm"):
    hits = spark.createDataFrame(HITS, "account_key string, entity_id string, match_class string").withColumn("business_date", F.lit(SCREENED)).withColumn(
        "list_snapshot_date", F.lit(S0)).withColumn("thresholds_version", F.lit("1"))
    truth = spark.createDataFrame(TRUTH, "account_key string, planted_entity_id string, perturbation_type string").withColumn("planted_snapshot_date", F.lit(S0))
    given = {"screening_hit": hits, "screening_truth": truth}
    given = {J.screening_tables(source)[name]: frame for name, frame in {**given, **(change(given) if change else {})}.items()}
    written = {}
    code = J.run_screening(spark, source, str(SCREENED), "run-1", read=given.__getitem__, write=lambda df, table, _: written.__setitem__(table, df.collect()), record=lambda rows: None)
    return code, written


def test_the_screening_is_written_with_the_list_and_the_thresholds_it_belongs_to(spark):
    code, written = screening(spark)
    [(table, rows)] = written.items()
    assert code == 0 and table == "aml_ibm.gold.screening_performance" and {r["perturbation_type"] for r in rows} == {"TYPO", "ALIAS", M.ALL}
    assert {(r["business_date"], r["list_snapshot_date"], r["thresholds_version"], r["source_system"]) for r in rows} == {(SCREENED, S0, "1", "IBM")}


@pytest.mark.parametrize("change", [
    lambda given: {"screening_hit": given["screening_hit"].where("false")},
    lambda given: {"screening_truth": given["screening_truth"].where("false")},
    lambda given: {"screening_hit": given["screening_hit"].withColumn("thresholds_version", F.when(F.col("account_key") == "a", "2").otherwise("1"))},
    lambda given: {"screening_truth": given["screening_truth"].withColumn("planted_snapshot_date", F.lit(dt.date(2026, 6, 1)))},
], ids=["no hit", "no planted name", "two versions of the thresholds", "another list"])
def test_a_screening_that_cannot_be_compared_is_not_written(spark, change):
    assert screening(spark, change) == (1, {})


def test_ibm_has_no_rule_yet():
    with pytest.raises(SystemExit):
        J.rule_tables("ibm")
