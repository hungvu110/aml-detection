"""Silver to the features of each ACH transfer of IBM, one month at a time (UC6, step 1 of the model that scores transfers).

    silver_to_transfer_features.py <YYYY-MM> --run-id <id>

Reads `silver.transaction` of the month and of the 28 days before it, and the pairs of `features.account_counterparty`, builds `features.ach_transfer_daily`, opens
the quality gate, and only when it is open replaces the days of the month. Running a month again gives the same rows. Runs as svc-pipeline, without the catalog
`aml_labels`: the features never see a label, and the training set, which does, is made by another job.
"""
import argparse
import os
import time
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.file_count import files_for
from aml_ingestion.job import contracts_dir, write_dq
from aml_ingestion.log import Log
from aml_processing import silver_static as S, transfer_features as TF
from aml_processing.rules_job import period
from aml_processing.transaction_job import _gate_and_write

CONTRACT = "features/ach_transfer_daily.odcs.yaml"
COLUMNS = ["txn_id", "business_date", "txn_ts", "source_partition", "from_account_key", "to_account_key", "is_cross_bank", "amount_base", "payment_type"]


def tables() -> dict[str, str]:
    return {"transaction": "aml_ibm.silver.transaction", "account_counterparty": "aml_ibm.features.account_counterparty", "account": "aml_ibm.silver.account",
            "ach_transfer_daily": "aml_ibm.features.ach_transfer_daily"}


def replace_days(first: date, last: date):
    def write(df: DataFrame, table: str, _day: str) -> None:
        # a day is a partition: as many files as the rows need, each with whole days
        files = max(1, files_for(df.count()))
        df.repartitionByRange(files, "business_date").sortWithinPartitions("business_date", "from_account_key").writeTo(table).overwrite(
            F.expr(f"business_date BETWEEN DATE'{first}' AND DATE'{last}'"))
    return write


def run(spark, month: str, run_id: str, read=None, write=None, record=write_dq, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started, read = time.monotonic(), read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names, (first, last) = tables(), period(month)
    start = first - timedelta(days=TF.BEFORE_DAYS)

    log.section("1/6 job")
    log.info("the features of the ACH transfers started", first_day=first, last_day=last, history_from=start, run_id=run_id)
    log.section("2/6 read silver and the pairs")
    transaction = TF.ach_transfers(read(names["transaction"]).where(F.col("business_date").between(F.lit(start), F.lit(last))).select(*COLUMNS)).persist()
    built = None
    try:
        rows = transaction.where(F.col("business_date") >= F.lit(first)).count()
        log.info("ACH transfers of the month", rows=rows)
        if not rows:
            log.section("result: failed, nothing written")
            log.error("no ACH transfer in the month: silver is not loaded, or the name of the payment type has changed")
            return 1
        log.section("3/6 build the features")
        contract = contract_rules.load(os.path.join(contracts_dir(), CONTRACT))
        frame = TF.ach_transfer_daily(transaction, read(names["account_counterparty"]), first, last)
        built = S.with_control(frame, source=S.IBM, run_id=run_id, loaded_at=datetime.now(timezone.utc).replace(tzinfo=None), schema_version=str(contract["version"])).select(
            *[p["name"] for p in contract["schema"][0]["properties"]]).persist()
        made = built.count()
        log.info("features built", rows=made, columns=len(built.columns))
        if made != rows:
            log.section("result: failed, nothing written")
            log.error(f"{rows} transfers gave {made} rows: a join lost or doubled some")
            return 1
        return _gate_and_write(spark, [(names["ach_transfer_daily"], contract, built)], S.IBM, str(last), last, run_id, rows, names, read, write or replace_days(first, last), record, log, started)
    finally:
        transaction.unpersist()
        if built is not None:
            built.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("month", help="YYYY-MM")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.month, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the features of the ACH transfers failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
