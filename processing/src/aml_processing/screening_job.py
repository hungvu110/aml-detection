"""UC2: the names of the accounts of one source against the sanctions and PEP list (doc 02, doc 03 `gold.screening_hit`).

    screen_names.py <source> <business_date> --run-id <id>

Compares the names of `silver.account_ext` with the newest snapshot of `aml_shared.reference.watchlist_entity`, opens the quality gate, and replaces the hits of
that day. All accounts at once: they are the same every day here, and a new list means that every customer is screened again (doc 02).

Runs as svc-screen, the only identity besides svc-pipeline that may read a customer name (C3). No name of a customer is written or logged: a hit has the account
and the name of the list, which is public. It still tells about what the customer is called: that is what a screening finds. The results of the gate are in the log of the job: only svc-pipeline writes `dq_result`.
"""
import argparse
import os
import time
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir
from aml_ingestion.log import Log
from aml_processing import screening as X, silver_static as S
from aml_processing.rules_job import in_the_log_only
from aml_processing.transaction_job import _gate_and_write

CONTRACT = "gold/screening_hit.odcs.yaml"


def tables(source: str) -> dict[str, str]:
    if source not in X.NAME_COLUMN:
        raise SystemExit(f"unknown source {source!r}")
    return {"account_ext": f"aml_{source}.silver.account_ext", "account": f"aml_{source}.silver.account",
            "watchlist_entity": "aml_shared.reference.watchlist_entity", "screening_hit": f"aml_{source}.gold.screening_hit"}


def replace_hits(df: DataFrame, table: str, business_date: str) -> None:
    df.coalesce(1).writeTo(table).overwrite(F.expr(f"business_date = DATE'{business_date}'"))


def run(spark, source: str, business_date: str, run_id: str, read=None, write=replace_hits, record=in_the_log_only, thresholds_path: str | None = None,
        log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    read = read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names, day = tables(source), date.fromisoformat(business_date)
    thresholds = X.load_thresholds(thresholds_path)

    log.section("1/6 job")
    log.info("the screening started", source=source, business_date=day, run_id=run_id, version=thresholds.version, match_score=thresholds.match_score,
             review_score=thresholds.review_score)
    log.section("2/6 read the names")
    snapshot = read(names["watchlist_entity"]).agg(F.max("snapshot_date")).first()[0]
    if snapshot is None:
        raise SystemExit(f"{names['watchlist_entity']} is empty: load the list first")
    accounts = X.customers(read(names["account_ext"]), source).persist()
    listed = X.list_names(read(names["watchlist_entity"]).where(F.col("snapshot_date") == F.lit(snapshot))).persist()
    built = None
    try:
        norms = [r["customer_norm"] for r in accounts.select("customer_norm").distinct().limit(X.MAX_NAMES + 1).collect()]
        if not norms or len(norms) > X.MAX_NAMES:
            raise SystemExit(f"{len(norms)} names to screen: there must be some, and at most {X.MAX_NAMES} without blocking")
        with_name = accounts.count()
        log.info("names read", list_snapshot_date=snapshot, accounts_with_a_name=with_name, distinct_names=len(norms), names_of_the_list=listed.count())
        log.section("3/6 compare")
        contract = contract_rules.load(os.path.join(contracts_dir(), CONTRACT))
        columns = [p["name"] for p in contract["schema"][0]["properties"]]
        found = (X.hits(accounts, X.matches(listed, norms, thresholds.review_score), thresholds).withColumn("business_date", F.lit(day))
                 .withColumn("list_snapshot_date", F.lit(snapshot)).withColumn("thresholds_version", F.lit(thresholds.version)).withColumn("status", F.lit("PENDING"))
                 .withColumn("hit_id", F.substring(F.sha2(F.concat_ws("|", F.lit("SCREENING"), "thresholds_version", "account_key", "entity_id",
                                                                      F.col("business_date").cast("string"), F.col("list_snapshot_date").cast("string")), 256), 1, 32)))
        built = S.with_control(found, source=source, run_id=run_id, loaded_at=datetime.now(timezone.utc).replace(tzinfo=None),
                               schema_version=str(contract["version"])).select(*columns).persist()
        for row in built.groupBy("match_class").agg(F.count("*").alias("hits"), F.countDistinct("account_key").alias("accounts")).collect():
            log.info("hits", match_class=row["match_class"], hits=row["hits"], accounts=row["accounts"])
        return _gate_and_write(spark, [(names["screening_hit"], contract, built)], source, business_date, day, run_id, with_name, names, read, write, record, log, started)
    finally:
        for frame in (accounts, listed, built):
            if frame is not None:
                frame.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", choices=sorted(X.NAME_COLUMN))
    parser.add_argument("business_date", help="the day of the screening")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.source, args.business_date, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the screening failed", error_type=type(error).__name__)
        raise
    finally:
        spark.stop()
