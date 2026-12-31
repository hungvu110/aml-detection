"""UC1: the risk tier of every customer, for each day of one month or for one day (doc 02, doc 03 `gold.customer_risk_daily`).

    score_customers.py <source> <YYYY-MM or YYYY-MM-DD> --run-id <id>

Reads `features.account_profile` and the silver `account_edge_daily` (and in `transaction` whether it is complete), scores with reference/risk_scorecard.yaml, opens the quality gate, and replaces the
days of the period. It runs before the rules of the same month: R5 needs the tiers. Runs as svc-detect, which can read neither a label nor a name
(doc 06 s4.2), so the results of the gate are in the log of the job only, as for the rules.
"""
import argparse
import os
import time
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir
from aml_ingestion.log import Log
from aml_processing import risk as K, silver_static as S
from aml_processing.rules_job import in_the_log_only, period
from aml_processing.transaction_job import _gate_and_write

CONTRACT = "gold/customer_risk_daily.odcs.yaml"


def tables(source: str) -> dict[str, str]:
    if source != S.AMLGENTEX:      # IBM declares neither an age nor an income (doc 02)
        raise SystemExit(f"there is no scorecard for the source {source!r}")
    return {"account_profile": f"aml_{source}.features.account_profile", "transaction": f"aml_{source}.silver.transaction",
            "account_edge_daily": f"aml_{source}.silver.account_edge_daily",
            "account": f"aml_{source}.silver.account", "customer_risk_daily": f"aml_{source}.gold.customer_risk_daily"}


def days_not_loaded(transaction, edge_daily, start: date, last: date) -> list[date]:
    """The days from `start` to `last` whose transfers are missing, from the first day of silver on: they would lower the scores and say nothing. A day must have
    a transaction, and an edge when one of its transactions is between two accounts (31 December 2025 has none)."""
    begins = transaction.agg(F.min("business_date")).first()[0]
    begin, inside = max(start, begins or start), F.col("business_date").between(F.lit(start), F.lit(last))
    between = F.coalesce(F.col("from_account_key") != F.col("to_account_key"), F.lit(False))
    has_transfer = dict(transaction.where(inside).groupBy("business_date").agg(F.max(between)).collect())
    has_edge = {row[0] for row in edge_daily.where(inside).select("business_date").distinct().collect()}
    days = [begin + timedelta(days=n) for n in range((last - begin).days + 1)]
    return [day for day in days if day not in has_transfer or (has_transfer[day] and day not in has_edge)]


def replace_scores(first: date, last: date):
    """A writer that replaces the days of the period. One file: a month has about 300 000 rows of a few numbers."""
    def write(df, table: str, _day: str) -> None:
        df.coalesce(1).writeTo(table).overwrite(F.expr(f"business_date BETWEEN DATE'{first}' AND DATE'{last}'"))
    return write


def run(spark, source: str, when: str, run_id: str, read=None, write=None, record=in_the_log_only, card_path: str | None = None, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    read = read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names = tables(source)
    first, last = period(when)
    card = K.load_scorecard(S.SOURCE_SYSTEM[source], card_path)
    start = first - timedelta(days=card.window_days - 1)

    log.section("1/6 job")
    log.info("the scoring of the customers started", source=source, first_day=first, last_day=last, run_id=run_id, scorecard=card.version)
    log.section("2/6 read the profiles and the transfers")
    profile = read(names["account_profile"]).persist()
    edge_daily = read(names["account_edge_daily"])
    edges = edge_daily.where(F.col("business_date").between(F.lit(start), F.lit(last))).persist()
    try:
        customers, days = profile.count(), (last - first).days + 1
        without = days_not_loaded(read(names["transaction"]), edge_daily, start, last)
        log.info("read", customers=customers, days=days, windows_reach_back_to=start)
        if not customers or without:
            log.section("result: failed, nothing written")
            log.error("no customer, or days whose transfers are not loaded: customers would look harmless", customers=customers, days=len(without),
                      first_missing=without[0] if without else None)
            return 1
        log.section("3/6 score the customers")
        contract = contract_rules.load(os.path.join(contracts_dir(), CONTRACT))
        columns = [p["name"] for p in contract["schema"][0]["properties"]]
        built = S.with_control(K.customer_risk(profile, edges, card, first, last), source=source, run_id=run_id,
                               loaded_at=datetime.now(timezone.utc).replace(tzinfo=None), schema_version=str(contract["version"])).select(*columns).persist()
        try:
            for row in built.groupBy("risk_tier").agg(F.count("*").alias("n"), F.countDistinct("account_key").alias("accounts")).orderBy("risk_tier").collect():
                log.info("customers scored", tier=row["risk_tier"], customer_days=row["n"], customers=row["accounts"])
            return _gate_and_write(spark, [(names["customer_risk_daily"], contract, built)], source, str(last), last, run_id, customers * days, names, read,
                                   write or replace_scores(first, last), record, log, started)
        finally:
            built.unpersist()
    finally:
        profile.unpersist()
        edges.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", choices=[S.AMLGENTEX])
    parser.add_argument("period", help="a month 2025-01, or a day 2025-01-05")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.source, args.period, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the scoring failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
