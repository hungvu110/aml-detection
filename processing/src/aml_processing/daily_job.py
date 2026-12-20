"""Silver to the daily account tables for one day of one source (doc 03, doc 08 s3).

    silver_to_daily.py <source> <business_date> --run-id <id>

Reads the silver `transaction` and the `txn_label` of the day, builds `account_edge_daily` (silver) and `account_label_daily` (aml_labels),
opens the quality gate on each of them, and only when both gates are open replaces the day in the two tables. Re-running a day gives the same
tables. For IBM the day holds every variant that the transactions of the day hold. Run as the identity svc-pipeline.
"""
import argparse
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir, write_dq
from aml_ingestion.log import Log
from aml_processing import silver_daily as D, silver_static as S
from aml_processing.transaction_job import _gate_and_write, replace_day


def tables(source: str) -> dict[str, str]:
    if source not in (S.AMLGENTEX, S.IBM):
        raise SystemExit(f"unknown source {source!r}")
    return {"transaction": f"aml_{source}.silver.transaction", "txn_label": f"aml_labels.{source}.txn_label", "account": f"aml_{source}.silver.account",
            "account_edge_daily": f"aml_{source}.silver.account_edge_daily", "account_label_daily": f"aml_labels.{source}.account_label_daily"}


def contract_file(table: str, source: str) -> str:
    return "silver/account_edge_daily.odcs.yaml" if table == "account_edge_daily" else f"labels/account_label_daily.{source}.odcs.yaml"


def run(spark, source: str, business_date: str, run_id: str, read=None, write=replace_day, record=write_dq, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    read = read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names = tables(source)
    day = datetime.strptime(business_date, "%Y-%m-%d").date()
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    on_day = F.col("business_date") == F.lit(business_date).cast("date")

    log.section("1/6 job")
    log.info("silver to the daily tables started", source=source, business_date=business_date, run_id=run_id)
    log.section("2/6 read silver")
    transaction = read(names["transaction"]).where(on_day).persist()
    txn_label = read(names["txn_label"]).where(on_day)
    source_rows = transaction.count()
    log.info("silver transactions of the day", rows=source_rows)

    log.section("3/6 build the daily tables")
    frames = {"account_edge_daily": D.account_edge_daily(transaction), "account_label_daily": D.account_label_daily(transaction, txn_label)}
    outputs = []
    try:
        for name, frame in frames.items():
            contract = contract_rules.load(os.path.join(contracts_dir(), contract_file(name, source)))
            columns = [p["name"] for p in contract["schema"][0]["properties"]]
            built = S.with_control(frame, source=source, run_id=run_id, loaded_at=loaded_at, schema_version=str(contract["version"])).select(*columns).persist()
            outputs.append((names[name], contract, built))
            log.info("daily table built", table=names[name], contract=contract["id"], version=contract["version"], columns=len(columns))
        return _gate_and_write(spark, outputs, source, business_date, day, run_id, source_rows, names, read, write, record, log, started)
    finally:
        transaction.unpersist()
        for _, _, built in outputs:
            built.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", choices=[S.AMLGENTEX, S.IBM])
    parser.add_argument("business_date")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.source, args.business_date, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("silver to the daily tables failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
