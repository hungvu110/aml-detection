"""Silver to the daily features of one day of one source, phase A (doc 03 `features`, doc 08 s3).

    silver_to_features.py <source> <business_date> --run-id <id>

Reads the silver `transaction` and `account_edge_daily` of the day and the state `features.account_counterparty`, builds `account_daily_agg` for the
day and the state rows of the pairs of the day, opens the quality gate on both, and only when both gates are open replaces the day of
`account_daily_agg` and then merges the state. Re-running a day gives the same tables. Run as svc-pipeline, without the catalog `aml_labels`:
nothing here may see a label (doc 08 principle 3).
"""
import argparse
import os
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir, write_dq
from aml_ingestion.log import Log
from aml_processing import features_daily as FD, silver_static as S
from aml_processing.transaction_job import _gate_and_write, replace_day

STATE_SCHEMA = ("account_key string, cpty_account_key string, direction string, first_date date, last_date date, n_tx_total int, "
                "amt_total decimal(18,4)")
STATE = "account_counterparty"


def tables(source: str) -> dict[str, str]:
    if source not in (S.AMLGENTEX, S.IBM):
        raise SystemExit(f"unknown source {source!r}")
    return {"transaction": f"aml_{source}.silver.transaction", "account_edge_daily": f"aml_{source}.silver.account_edge_daily",
            "account": f"aml_{source}.silver.account", "account_daily_agg": f"aml_{source}.features.account_daily_agg",
            STATE: f"aml_{source}.features.{STATE}"}


def empty_state(spark) -> DataFrame:
    return spark.createDataFrame([], STATE_SCHEMA)


def merge_state(df: DataFrame, table: str) -> None:
    """Insert the pairs the state does not know and replace the rows of those it knows (the rows already hold the day)."""
    df.createOrReplaceTempView("_counterparty_updates")
    on = " AND ".join(f"t.{c} = s.{c}" for c in FD.KEY)
    df.sparkSession.sql(f"MERGE INTO {table} t USING _counterparty_updates s ON {on} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


def write_features(df: DataFrame, table: str, business_date: str) -> None:
    if table.endswith(f".{STATE}"):
        merge_state(df, table)
    else:
        replace_day(df, table, business_date)


def run(spark, source: str, business_date: str, run_id: str, read=None, write=write_features, record=write_dq, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    read = read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names = tables(source)
    day = datetime.strptime(business_date, "%Y-%m-%d").date()
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    on_day = F.col("business_date") == F.lit(business_date).cast("date")

    log.section("1/6 job")
    log.info("silver to the daily features started", source=source, business_date=business_date, run_id=run_id)
    log.section("2/6 read silver and the counterparty state")
    transaction = read(names["transaction"]).where(on_day).persist()
    pairs = FD.directed_pairs(read(names["account_edge_daily"]).where(on_day)).persist()
    state = read(names[STATE])
    source_rows = transaction.count()
    log.info("silver transactions of the day", rows=source_rows, pairs=pairs.count())

    log.section("3/6 build the features")
    frames = {"account_daily_agg": FD.account_daily_agg(transaction, FD.with_is_new(pairs, state, day)),
              STATE: FD.counterparty_state(state, pairs, day)}  # in this order: the day is replaced before the state moves on
    outputs = []
    try:
        for name, frame in frames.items():
            contract = contract_rules.load(os.path.join(contracts_dir(), f"features/{name}.odcs.yaml"))
            columns = [p["name"] for p in contract["schema"][0]["properties"]]
            built = S.with_control(frame, source=source, run_id=run_id, loaded_at=loaded_at, schema_version=str(contract["version"])).select(*columns).persist()
            outputs.append((names[name], contract, built))
            log.info("features table built", table=names[name], contract=contract["id"], version=contract["version"], columns=len(columns))
        return _gate_and_write(spark, outputs, source, business_date, day, run_id, source_rows, names, read, write, record, log, started)
    finally:
        transaction.unpersist()
        pairs.unpersist()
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
        log.error("silver to the daily features failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
