"""The jobs of UC6 end to end: the tables are DataFrames handed to `read`, what they write is collected by `write`."""
import datetime as dt

import pytest
from pyspark.sql import functions as F

from aml_processing import measure as M, measure_job as J, rules as R, silver_static, silver_transaction

from test_measure import BOTH, FEB, HITS, JAN, TRUTH, TXNS, day, frames

S0 = dt.date(2026, 12, 10)
SCREENED = dt.date(2025, 1, 1)


def raised_by(given, detector="RULE"):
    """The alerts of test_measure.py do not say what raised them."""
    alerts = given["alert_raw"]
    return {**given, "alert_raw": alerts if "detector" in alerts.columns else alerts.withColumn("detector", F.lit(detector))}


def rules(spark, first=BOTH[0], last=BOTH[1], change=None):
    alerts, labels, bad_days, active, cases, normal = frames(spark)
    names = J.rule_tables("amlgentex")
    given = {"alert_raw": alerts, "txn_label": labels, "account_label_daily": bad_days, "account_daily_agg": active, "laundering_pattern": cases, "normal_pattern": normal}
    given = {names[name]: frame for name, frame in raised_by({**given, **(change(given) if change else {})}).items()}
    written, recorded = {}, []
    code = J.run_rules(spark, "amlgentex", str(first), str(last), "run-1", read=given.__getitem__, write=lambda df, table, _: written.__setitem__(table, df.collect()),
                       record=recorded.append)
    return code, written, recorded


def test_the_three_tables_are_written_and_pass_their_contracts(spark, capsys):
    code, written, recorded = rules(spark)
    assert code == 0 and [t.rsplit(".", 1)[1] for t in written] == list(J.RULE_TABLES["amlgentex"])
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


# IBM. HI-Large is what AMLGentex is above, so its numbers must be the same. LI-Large has one transaction and one alert of R4 on each of the same days, the
# first two laundering. HI-Large gets an alert of R9 on trial on the days without one: a version on trial changes nothing for the others.
DAYS = sorted({n for n, _ in TXNS.values()})


def keyed(df, column, prefix):
    return df.withColumn(column, F.concat(F.lit(prefix), F.col(column)))


def ibm_frames(spark):
    alerts, labels, bad_days, active, cases, _ = frames(spark)
    key = "ibm|HI-Large|"
    low = [(f"b{n}", "R4", "1", "ibm|LI-Large|m", day(n), [f"t{n}"], False) for n in DAYS]
    low_labels = [(f"t{n}", day(n), i < 2, "LI-Large|c1" if i < 2 else None) for i, n in enumerate(DAYS)]
    alerts = alerts.unionByName(spark.createDataFrame([(f"q{n}", "R9", "1", "x", day(n), ["n1"], True) for n in (5, 20, 34)], alerts.schema))
    given = {
        "alert_raw": keyed(alerts, "account_key", key).unionByName(spark.createDataFrame(low, alerts.schema)),
        "txn_label": keyed(labels, "pattern_id", "HI-Large|").unionByName(spark.createDataFrame(low_labels, labels.schema)),
        "account_label_daily": keyed(bad_days, "account_key", key).unionByName(spark.createDataFrame([("ibm|LI-Large|m", day(n), True) for n in DAYS[:2]], "account_key string, business_date date, is_sar_day boolean")),
        "account_daily_agg": keyed(active, "account_key", key).unionByName(spark.createDataFrame([("ibm|LI-Large|m", day(n)) for n in DAYS], active.schema)),
        "laundering_pattern": keyed(cases, "pattern_id", "HI-Large|").unionByName(spark.createDataFrame([("LI-Large|c1", "ibm|LI-Large|m", "stack", day(5))], cases.schema)),
    }
    of = F.when(F.col("txn_id").startswith("t"), "LI-Large").otherwise("HI-Large")
    return {**given, "transaction": given["txn_label"].select("txn_id", "business_date", of.alias("source_partition"))}


@pytest.fixture(autouse=True)
def every_day_is_busy(monkeypatch):
    monkeypatch.setattr(J, "BUSY_DAY", 1)


def ibm_rules(spark, change=None, first=BOTH[0], last=BOTH[1]):
    given = ibm_frames(spark)
    names, written, recorded = J.rule_tables("ibm"), {}, []
    given = {names[name]: frame for name, frame in raised_by({**given, **(change(given) if change else {})}).items()}
    code = J.run_rules(spark, "ibm", str(first), str(last), "run-1", read=given.__getitem__, write=lambda df, table, _: written.__setitem__(table, df.collect()), record=recorded.append)
    return code, written, recorded


def totals(rows, variant=None):
    """The rows without what says where and when they come from."""
    return sorted(str({k: v for k, v in r.asDict().items() if k not in ("variant", "loaded_at", "source_system")}) for r in rows if variant is None or r["variant"] == variant)


def test_each_data_set_of_ibm_is_measured_alone_and_by_the_same_rules_as_amlgentex(spark):
    code, written, recorded = ibm_rules(spark)
    _, expected, _ = rules(spark)
    assert code == 0 and list(written) == ["aml_ibm.gold.rule_performance", "aml_ibm.gold.typology_coverage"]
    assert len(recorded) == 2 and all(row[-2] is True for rows in recorded for row in rows)
    for name in J.RULE_TABLES["ibm"]:
        rows = written[f"aml_ibm.gold.{name}"]
        assert {r["variant"] for r in rows} == {"HI-Large", "LI-Large"} and {r["source_system"] for r in rows} == {"IBM"}
        assert totals([r for r in rows if "rule_id" not in r or r["rule_id"] != "R9"], "HI-Large") == totals(expected[f"aml_amlgentex.gold.{name}"])


def test_the_other_data_set_has_its_own_numbers(spark):
    _, written, _ = ibm_rules(spark)
    found = {(r["rule_id"], r["level"]): r for r in written["aml_ibm.gold.rule_performance"] if r["variant"] == "LI-Large" and (r["period_start"], r["period_end"]) == BOTH}
    assert {rule for rule, _ in found} == {"R4", M.ALL}
    n = len(DAYS)
    assert [(r["n_alerts"], r["tp"], r["fp"], r["n_true"], r["n_population"]) for r in (found["R4", "ALERT"], found["R4", "TXN"], found["R4", "ACCOUNT"])] == [
        (n, 2, n - 2, None, None), (n, 2, n - 2, 2, n), (n, 1, 0, 1, 1)]
    [cases] = [r for r in written["aml_ibm.gold.typology_coverage"] if r["variant"] == "LI-Large" and r["typology"] == "stack" and (r["period_start"], r["period_end"]) == BOTH]
    assert (cases["n_true"], cases["n_detected"], cases["detected_by"]) == (1, 1, {"R4": 1})


def not_low(given, name, column, days="true"):
    """The table without the rows of LI-Large on those days."""
    return {name: given[name].where(f"NOT ({column} AND {days})")}


OF_LOW, FEBRUARY = "account_key LIKE 'ibm|LI-Large|%'", "business_date >= '2025-02-01'"


def test_a_month_in_which_a_data_set_has_no_transaction_has_no_row(spark):
    def only_january(given):
        return {**not_low(given, "alert_raw", OF_LOW, FEBRUARY), **not_low(given, "transaction", "source_partition = 'LI-Large'", FEBRUARY)}

    code, written, _ = ibm_rules(spark, only_january)
    assert code == 0
    for rows in written.values():
        assert {(r["period_start"], r["period_end"]) for r in rows if r["variant"] == "LI-Large"} == {JAN, BOTH}
        assert {(r["period_start"], r["period_end"]) for r in rows if r["variant"] == "HI-Large"} == {JAN, FEB, BOTH}


def test_a_day_with_few_transactions_may_have_no_alert(spark, monkeypatch):
    monkeypatch.setattr(J, "BUSY_DAY", 100)
    code, written, _ = ibm_rules(spark, lambda given: not_low(given, "alert_raw", OF_LOW, "business_date = '2025-01-20'"))
    assert code == 0 and written


def test_the_data_set_is_read_from_the_keys_that_the_silver_jobs_make(spark):
    """On 1 Jan 2027 the filter looked for `IBM|` and the keys begin with `ibm|`: every alert was left out, and every recall was 0."""
    raw = spark.createDataFrame([(v, "HI-Large", "1", "x") for v in ("HI-Large", "LI-Large")], "variant string, other string, bank_id string, account_number string")
    for key in (silver_static._ibm_key(raw), silver_transaction._ibm_key(F.col("bank_id"), F.col("account_number"))):
        made = raw.withColumn("account_key", key)
        for variant in ("HI-Large", "LI-Large"):
            assert [r["variant"] for r in M.of_variant(made, variant, "account_key").collect()] == [variant]
        assert M.with_variant(made.withColumnRenamed("variant", "was")).where("was = variant").count() == 2


def test_an_alert_that_belongs_to_no_data_set_stops_the_measurement(spark):
    def one_lost(given):
        lost = given["alert_raw"].where("alert_id = 'a1'").withColumn("alert_id", F.lit("lost")).withColumn("account_key", F.lit("ibm|Other|1|x"))
        return {"alert_raw": given["alert_raw"].unionByName(lost)}

    assert ibm_rules(spark, one_lost) == (1, {}, [])


@pytest.mark.parametrize("change", [
    lambda given: not_low(given, "alert_raw", OF_LOW, "business_date = '2025-01-20'"),        # HI-Large has an alert on that day
    lambda given: not_low(given, "account_label_daily", OF_LOW, "business_date = '2025-01-06'"),      # and a laundering account on this one
    lambda given: {"transaction": given["transaction"].where("false")},
    lambda given: {"txn_label": given["txn_label"].where("txn_id <> 'n2'")},
], ids=["a day of one data set without an alert", "a day of one data set without accounts", "no transaction", "a transaction without a label"])
def test_what_cannot_be_measured_of_ibm_is_not_written(spark, change):
    assert ibm_rules(spark, change) == (1, {}, [])


def test_a_source_that_is_not_known_is_refused():
    with pytest.raises(SystemExit):
        J.rule_tables("other")


def test_the_labels_are_read_as_far_back_as_the_rules_of_ibm_look():
    assert J.LOOK_BACK.days >= R.lookback_days(R.load_rules("IBM"))


def test_the_alerts_of_the_model_are_not_measured_and_hide_no_day_without_the_rules(spark):
    """LI-Large has one alert a day, of a rule. When it is the model's on one day, the rules did not run there."""
    def by_the_model(where):
        return lambda given: {"alert_raw": given["alert_raw"].withColumn("detector", F.when(F.expr(where), "ML").otherwise("RULE"))}
    assert ibm_rules(spark, by_the_model(f"{OF_LOW} AND business_date = '2025-01-20'"))[:2] == (1, {})
    extra = ibm_rules(spark, lambda given: {"alert_raw": given["alert_raw"].withColumn("detector", F.lit("RULE")).unionByName(
        given["alert_raw"].limit(1).withColumn("alert_id", F.lit("m1")).withColumn("rule_id", F.lit("transfer_model")).withColumn("detector", F.lit("ML")))})
    assert extra[0] == 0 and {r["rule_id"] for r in extra[1]["aml_ibm.gold.rule_performance"]} == {"R2", "R3", "R4", "R9", M.ALL}
