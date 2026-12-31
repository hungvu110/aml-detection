"""UC6: how good the alerts are, measured against the labels (doc 02, doc 03 `gold.rule_performance` and the tables beside it).

    measure.py rules <source> <first day> <last day> --run-id <id>        alerts of UC3 and UC4, each month of the range and the whole
    measure.py screening <source> <day> --run-id <id>                     hits of UC2 of that day

Reads `aml_labels`, so it runs as svc-eval, which may write nothing that the detection reads. What it writes are totals: no account, no transaction and no case
has a row (class C6). It changes no threshold: that is a pull request on reference/, after somebody has read these numbers. The results of the gate are in the
log of the job, as for the other jobs that are not svc-pipeline.
"""
import argparse
import os
import time
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir
from aml_ingestion.log import Log
from aml_processing import measure as M, silver_static as S
from aml_processing.rules_job import in_the_log_only
from aml_processing.transaction_job import _gate_and_write

RULE_TABLES = ("rule_performance", "typology_coverage", "fp_by_normal_pattern")


def rule_tables(source: str) -> dict[str, str]:
    if source != S.AMLGENTEX:      # IBM has no rule yet, and no labels of normal behaviour
        raise SystemExit(f"there is nothing to measure for the source {source!r} yet")
    labels = {name: f"aml_labels.{source}.{name}" for name in ("txn_label", "account_label_daily", "laundering_pattern", "normal_pattern")}
    return {"alert_raw": f"aml_{source}.gold.alert_raw", "account_daily_agg": f"aml_{source}.features.account_daily_agg", **labels,
            **{name: f"aml_{source}.gold.{name}" for name in RULE_TABLES}}


def screening_tables(source: str) -> dict[str, str]:
    if source not in S.SOURCE_SYSTEM:
        raise SystemExit(f"unknown source {source!r}")
    return {"screening_hit": f"aml_{source}.gold.screening_hit", "screening_truth": f"aml_labels.{source}.screening_truth",
            "screening_performance": f"aml_{source}.gold.screening_performance"}


def replace_periods(first: date, last: date):
    """Every period inside the range, so that measuring again never leaves a row of the time before."""
    def write(df: DataFrame, table: str, day: str) -> None:
        df.coalesce(1).writeTo(table).overwrite(F.expr(f"period_start >= DATE'{first}' AND period_end <= DATE'{last}'"))
    return write


def replace_screening(df: DataFrame, table: str, day: str) -> None:
    df.coalesce(1).writeTo(table).overwrite(F.expr(f"business_date = DATE'{day}'"))


def _built(name: str, frame: DataFrame, source: str, run_id: str) -> tuple[dict, DataFrame]:
    contract = contract_rules.load(os.path.join(contracts_dir(), f"gold/{name}.odcs.yaml"))
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    return contract, S.with_control(frame, source=source, run_id=run_id, loaded_at=loaded_at, schema_version=str(contract["version"])).select(
        *[p["name"] for p in contract["schema"][0]["properties"]]).persist()


def _nothing(log: Log, why: str) -> int:
    log.section("result: failed, nothing written")
    log.error(why)
    return 1


def run_rules(spark, source: str, first_day: str, last_day: str, run_id: str, read=None, write=None, record=in_the_log_only, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started, read = time.monotonic(), read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names, first, last = rule_tables(source), date.fromisoformat(first_day), date.fromisoformat(last_day)
    if first > last:
        raise SystemExit(f"{first} is after {last}")
    in_range = F.col("business_date").between(F.lit(first), F.lit(last))

    log.section("1/6 job")
    log.info("the measurement of the rules started", source=source, first_day=first, last_day=last, run_id=run_id)
    log.section("2/6 read the alerts and the labels")
    # with the alerts after the range: they can point at transactions and cases inside it, and a month must not get other numbers when it is measured alone
    alerts, labels = read(names["alert_raw"]).where(F.col("business_date") >= F.lit(first)).persist(), read(names["txn_label"])
    found = M.evidence(alerts, labels).persist()
    frames = [alerts, found]
    try:
        n_alerts, unlabelled = alerts.where(in_range).count(), M.without_label(found)
        log.info("alerts of the period", alerts=n_alerts, alerts_after_it=alerts.count() - n_alerts, transactions=found.select("txn_id").distinct().count())
        if not n_alerts:
            return _nothing(log, "no alert in the period: the rules did not run, and zeros everywhere would look like bad rules")
        if unlabelled:
            return _nothing(log, f"{unlabelled} transactions of the alerts have no label: a wrong alert and an unknown one would look the same")
        labels, bad_days, active = (read(names[name]).where(in_range) for name in ("txn_label", "account_label_daily", "account_daily_agg"))
        cases, normal = read(names["laundering_pattern"]), read(names["normal_pattern"])
        for name, frame in (("txn_label", labels), ("account_daily_agg", active), ("laundering_pattern", cases), ("normal_pattern", normal)):
            if not frame.limit(1).count():
                return _nothing(log, f"{names[name]} has nothing for the period: the numbers would be zeros that nobody measured")
        if missing := M.days_without_accounts(labels, bad_days):
            return _nothing(log, f"{missing} days with laundering are not in {names['account_label_daily']}: every account of those days would look innocent")
        log.section("3/6 compare")
        spans = M.periods(spark, first, last)
        results = {
            "rule_performance": M.rule_performance(alerts, found, labels, bad_days, active, spans),
            "typology_coverage": M.typology_coverage(found, cases, spans),
            "fp_by_normal_pattern": M.fp_by_normal_pattern(alerts, found, normal, active, spans),
        }
        outputs = [(names[name], *_built(name, frame, source, run_id)) for name, frame in results.items()]
        frames += [built for *_, built in outputs]
        _say(log, outputs, first, last)
        return _gate_and_write(spark, outputs, source, str(last), last, run_id, n_alerts, names, read, write or replace_periods(first, last), record, log, started)
    finally:
        for frame in frames:
            frame.unpersist()


def _say(log: Log, outputs: list, first: date, last: date) -> None:
    """The numbers of the whole range, for whoever reads the log. They are totals, as in the tables."""
    whole = (F.col("period_start") == F.lit(first)) & (F.col("period_end") == F.lit(last))
    performance, coverage = outputs[0][2], outputs[1][2]
    for r in performance.where(whole).orderBy("level", "rule_id", "rule_version").collect():
        log.info("rule measured", rule=r["rule_id"], version=r["rule_version"], level=r["level"], alerts=r["n_alerts"], tp=r["tp"], fp=r["fp"], precision=_short(r["precision"]),
                 recall=_short(r["recall"]), base_rate=_short(r["base_rate"]), unique_tp=r["unique_tp"])
    for r in coverage.where(whole).orderBy("typology").collect():
        log.info("typology measured", typology=r["typology"], cases=r["n_true"], detected=r["n_detected"], recall=_short(r["recall"]),
                 by=",".join(f"{k}:{v}" for k, v in sorted(r["detected_by"].items())) or "nobody")


def _short(value: float | None) -> str:
    return "-" if value is None else f"{value:.4f}"


def run_screening(spark, source: str, business_date: str, run_id: str, read=None, write=replace_screening, record=in_the_log_only, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started, read = time.monotonic(), read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names, day = screening_tables(source), date.fromisoformat(business_date)

    log.section("1/6 job")
    log.info("the measurement of the screening started", source=source, business_date=day, run_id=run_id)
    log.section("2/6 read the hits and the planted names")
    hits, truth = read(names["screening_hit"]).where(F.col("business_date") == F.lit(day)).persist(), read(names["screening_truth"]).persist()
    frames = [hits, truth]
    try:
        versions = [tuple(r) for r in hits.select("list_snapshot_date", "thresholds_version").distinct().collect()]
        n_truth = truth.count()
        log.info("hits of the day", hits=hits.count(), planted_accounts=n_truth, versions=len(versions))
        if len(versions) != 1:
            return _nothing(log, f"{len(versions)} versions of the list or of the thresholds on that day: there must be one, or the numbers belong to none")
        if not n_truth:
            return _nothing(log, "no planted name: there is nothing to compare with")
        planted = {r[0] for r in truth.select("planted_snapshot_date").distinct().collect()}
        snapshot, thresholds = versions[0]
        if planted != {snapshot}:
            return _nothing(log, f"the names were planted from the list of {sorted(map(str, planted))}, and screened against that of {snapshot}")
        log.section("3/6 compare")
        frame = (M.screening_performance(hits, truth).withColumn("business_date", F.lit(day)).withColumn("list_snapshot_date", F.lit(snapshot))
                 .withColumn("thresholds_version", F.lit(thresholds)))
        outputs = [(names["screening_performance"], *_built("screening_performance", frame, source, run_id))]
        frames.append(outputs[0][2])
        for r in outputs[0][2].orderBy("perturbation_type").collect():
            log.info("screening measured", altered=r["perturbation_type"], planted=r["n_true"], match=r["n_match"], review=r["n_review"], missed=r["n_missed"],
                     recall_match=_short(r["recall_match"]), recall_any=_short(r["recall_any"]), precision_match=_short(r["precision_match"]))
        return _gate_and_write(spark, outputs, source, business_date, day, run_id, n_truth, names, read, write, record, log, started)
    finally:
        for frame in frames:
            frame.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    what = parser.add_subparsers(dest="what", required=True)
    rules, screening = what.add_parser("rules"), what.add_parser("screening")
    rules.add_argument("source", choices=[S.AMLGENTEX])
    rules.add_argument("first_day")
    rules.add_argument("last_day")
    screening.add_argument("source", choices=sorted(S.SOURCE_SYSTEM))
    screening.add_argument("business_date", help="the day of the screening")
    for one in (rules, screening):
        one.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        if args.what == "rules":
            return run_rules(spark, args.source, args.first_day, args.last_day, args.run_id, log=log)
        return run_screening(spark, args.source, args.business_date, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the measurement failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
