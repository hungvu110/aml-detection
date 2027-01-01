"""UC3: silver to the alerts of the rules, for one month or one day of one source (doc 02, doc 03 `gold.alert_raw`).

    detect_rules.py <source> <YYYY-MM or YYYY-MM-DD> --run-id <id>

Reads the silver `transaction`, the first-seen pairs `features.account_counterparty`, for AMLGentex the risk tiers `gold.customer_risk_daily` (UC1, for
R5) and for IBM the banks `silver.bank` (for R4), runs the rules of reference/rules.yaml, opens the quality gate, and replaces the alerts of the rules in
the period. Running a period again gives the same alerts, and removes those of a version that is gone.
AMLGentex a month at a time, because a year day by day is 365 Spark jobs that each last longer to start than to run. IBM a day at a time: a day has up to
7 million transactions, and a month would not fit in the one executor of a job.

Runs as svc-detect, which cannot read a label (doc 06 s4.2). The alerts of UC2 and UC4 are in the same table and are left alone. The results of the gate
are in the log of the job only: `dq_result` is written by svc-pipeline alone (a golden question of the access policy, doc 14 s10).
"""
import argparse
import calendar
import os
import re
import time
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir
from aml_ingestion.log import Log
from aml_processing import rules as R, silver_static as S
from aml_processing.transaction_job import _gate_and_write

CONTRACT = "gold/alert_raw.odcs.yaml"
# what the rules read of a transaction; kept in memory, so no column more
COLUMNS = ["txn_id", "business_date", "txn_ts", "source_partition", "from_account_key", "to_account_key", "from_bank", "to_bank", "amount_base", "payment_type"]


def tables(source: str) -> dict[str, str]:
    if source not in S.SOURCE_SYSTEM:
        raise SystemExit(f"unknown source {source!r}")
    names = {"transaction": f"aml_{source}.silver.transaction", "account": f"aml_{source}.silver.account",
             "account_counterparty": f"aml_{source}.features.account_counterparty", "alert_raw": f"aml_{source}.gold.alert_raw"}
    if source == S.IBM:            # it declares neither an age nor an income, so it has no risk tiers; only it says what kind of bank an account is at
        return names | {"bank": f"aml_{source}.silver.bank"}
    return names | {"customer_risk_daily": f"aml_{source}.gold.customer_risk_daily"}


def period(text: str) -> tuple[date, date]:
    """The first and the last day of a month `2025-01`, or the day `2025-01-05` twice."""
    if re.fullmatch(r"\d{4}-\d{2}", text):
        first = date.fromisoformat(f"{text}-01")
        return first, first.replace(day=calendar.monthrange(first.year, first.month)[1])
    day = date.fromisoformat(text)
    return day, day


def replace_alerts(first: date, last: date, detector: str = "RULE"):
    """A writer that replaces the alerts of one detector in the period, and nothing else. One file: a month has a few dozen alerts."""
    def write(df, table: str, _day: str) -> None:
        df.coalesce(1).writeTo(table).overwrite(F.expr(f"detector = '{detector}' AND business_date BETWEEN DATE'{first}' AND DATE'{last}'"))
    return write


def days_without_tiers(risk, transaction, first: date, last: date) -> list[date]:
    """The days whose tiers R5 needs and that have none: from the day before the period to the day before its end. Silver may begin with the period: then no
    day before it can have a tier. That the tiers begin with it is no reason, for the month before may just have failed."""
    needed = {first + timedelta(days=n) for n in range(-1, (last - first).days)}
    found = {row[0] for row in risk.where(F.col("business_date").between(F.lit(min(needed)), F.lit(max(needed)))).select("business_date").distinct().collect()}
    missing = needed - found
    if missing == {first - timedelta(days=1)} and transaction.where(F.col("business_date") < F.lit(first)).isEmpty():
        return []
    return sorted(missing)


def in_the_log_only(rows: list[tuple]) -> None:
    """The gate logs every check that fails, and closes; svc-detect may not write `dq_result`."""


def run(spark, source: str, when: str, run_id: str, read=None, write=None, record=in_the_log_only, rules_path: str | None = None, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    read = read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names = tables(source)
    first, last = period(when)
    rules = R.load_rules(S.SOURCE_SYSTEM[source], rules_path)
    start = first - timedelta(days=R.lookback_days(rules))
    # a rule that looks at ACH only may look back for weeks, and ACH is one payment of eight on IBM: the other kinds are read for as long as the other rules need
    all_kinds = [rule for rule in rules if not rule.params.get("ach_only")]
    near = first - timedelta(days=R.lookback_days(all_kinds) if all_kinds else 0)

    log.section("1/6 job")
    log.info("the rules started", source=source, first_day=first, last_day=last, run_id=run_id, rules=",".join(f"{r.rule_id}v{r.version}" for r in rules))
    log.section("2/6 read silver and the first-seen pairs")
    in_reach = F.col("business_date").between(F.lit(start), F.lit(last))
    if near > start:
        in_reach &= (F.col("business_date") >= F.lit(near)) | (F.col("payment_type") == R.ACH)
    transaction = read(names["transaction"]).where(in_reach).select(*COLUMNS).persist()
    try:
        source_rows = transaction.where(F.col("business_date") >= F.lit(first)).count()       # not the days before it, or a period that is not loaded would pass
        log.info("silver transactions of the period", first_day=first, rows=source_rows, windows_reach_back_to=start)
        if not source_rows:
            log.section("result: failed, nothing written")
            log.error("no transaction in the period: silver is not loaded, and an empty answer would look like a quiet month")
            return 1
        risk = bank = None
        if "customer_risk_daily" in names:
            risk = read(names["customer_risk_daily"])
            without = days_without_tiers(risk, read(names["transaction"]), first, last)
            if without:
                log.section("result: failed, nothing written")
                log.error("days without the risk tiers of UC1: R5 would find nobody of high risk", days=len(without), first_missing=without[0])
                return 1
        if "bank" in names:
            bank = read(names["bank"])
            if bank.where(F.col("bank_category") == R.CRYPTO_EXCHANGE).isEmpty():
                log.section("result: failed, nothing written")
                log.error("no crypto exchange among the banks: silver is not loaded, and R4 would find nothing without a word")
                return 1
        log.section("3/6 run the rules")
        contract = contract_rules.load(os.path.join(contracts_dir(), CONTRACT))
        columns = [p["name"] for p in contract["schema"][0]["properties"]]
        found = R.alerts(transaction, read(names["account_counterparty"]), rules, first, last, risk, bank)
        built = S.with_control(found, source=source, run_id=run_id, loaded_at=datetime.now(timezone.utc).replace(tzinfo=None),
                               schema_version=str(contract["version"])).select(*columns).persist()
        try:
            raised = {(r["rule_id"], r["rule_version"]): (r["alerts"], r["accounts"]) for r in
                      built.groupBy("rule_id", "rule_version").agg(F.count("*").alias("alerts"), F.countDistinct("account_key").alias("accounts")).collect()}
            for rule in rules:
                alerts, accounts = raised.get((rule.rule_id, rule.version), (0, 0))
                log.info("rule run", rule=rule.rule_id, version=rule.version, shadow=rule.is_shadow, alerts=alerts, accounts=accounts)
            return _gate_and_write(spark, [(names["alert_raw"], contract, built)], source, str(last), last, run_id, source_rows, names, read,
                                   write or replace_alerts(first, last), record, log, started)
        finally:
            built.unpersist()
    finally:
        transaction.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", choices=sorted(S.SOURCE_SYSTEM))
    parser.add_argument("period", help="a month 2025-01, or a day 2025-01-05")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.source, args.period, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the rules failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
