"""Bronze to silver for the static sets of one source (doc 03, doc 08 s3).

    bronze_to_silver_static.py <source> <business_date> --run-id <id>

Builds the silver tables that come from the static bronze sets (AMLGentex: `account`, `account_ext` and, without the names,
`features.account_profile`; IBM: the first two and `bank`, for every variant at once), opens the quality gate on each of them, and only when every gate is open replaces the whole of each table. Re-running gives the same
tables. Run as the identity svc-pipeline (the DAG and `dags/aml_common/spark_app.py` see to that).
"""
import argparse
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules, gate as quality, results as dq
from aml_ingestion.file_count import files_for
from aml_ingestion.job import contracts_dir, write_dq
from aml_ingestion.log import Log
from aml_processing import silver_static as S


@dataclass(frozen=True)
class Output:
    table: str                              # the name in Unity Catalog, such as aml_ibm.silver.account
    contract_file: str
    build: Callable[[dict[str, DataFrame]], DataFrame]
    source_rows: Callable[[dict[str, DataFrame]], int] | None = None   # the rows that the table must have, counted on its bronze source (if a rule needs it)


def _outputs(source: str) -> tuple[dict[str, str], list[Output]]:
    """(the bronze tables the job reads, the silver tables it writes)."""
    catalog = f"aml_{source}"
    silver = lambda name: f"{catalog}.silver.{name}"  # noqa: E731
    if source == S.AMLGENTEX:
        reads = {"accounts": f"{catalog}.bronze.accounts", "names": f"{catalog}.bronze.customer_name_seed"}
        return reads, [
            Output(silver("account"), "silver/account.odcs.yaml", lambda b: S.amlgentex_account(b["accounts"]), lambda b: b["accounts"].count()),
            Output(silver("account_ext"), "silver/account_ext.amlgentex.odcs.yaml", lambda b: S.amlgentex_account_ext(b["accounts"], b["names"]),
                   lambda b: b["accounts"].count()),
            Output(f"{catalog}.features.account_profile", "features/account_profile.amlgentex.odcs.yaml", lambda b: S.amlgentex_account_profile(b["accounts"]),
                   lambda b: b["accounts"].count()),
        ]
    if source == S.IBM:
        reads = {"accounts": f"{catalog}.bronze.accounts", "planted": f"{catalog}.bronze.entity_name_seed"}
        return reads, [
            Output(silver("account"), "silver/account.odcs.yaml", lambda b: S.ibm_account(b["accounts"]), lambda b: b["accounts"].count()),
            Output(silver("account_ext"), "silver/account_ext.ibm.odcs.yaml", lambda b: S.ibm_account_ext(b["accounts"], b["planted"]),
                   lambda b: b["accounts"].count()),
            Output(silver("bank"), "silver/bank.ibm.odcs.yaml", lambda b: S.ibm_bank(b["accounts"]),
                   lambda b: b["accounts"].select("variant", "bank_id").distinct().count()),
        ]
    raise SystemExit(f"unknown source {source!r}")


def write_table(df: DataFrame, table: str) -> None:
    """Replace every row of the table (an overwrite by condition: a plain `true` is a truncate, which Delta refuses on this path). It never
    creates, drops or replaces the table (schema_apply creates it). The frame was persisted, so its file count is set here (IBM `bank` was 200 files)."""
    df.coalesce(files_for(df.count())).writeTo(table).overwrite(F.col("source_system").isin(*S.SOURCE_SYSTEM.values()))


def run(spark, source: str, business_date: str, run_id: str, read=None, write=write_table, record=write_dq, log: Log | None = None,
        plan=_outputs, parents=None, what: str = "bronze to silver") -> int:
    """`plan(source)` gives (the bronze tables to read, the outputs). `parents(source)` ({name: table}) are the tables that a `keys_in_parent` rule
    looks the keys up in. `what` is the name of the job in the log."""
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    read = read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    reads, outputs = plan(source)
    day = datetime.strptime(business_date, "%Y-%m-%d").date()
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)

    log.section("1/5 job")
    log.info(f"{what} started", source=source, business_date=business_date, run_id=run_id, tables=",".join(o.table for o in outputs))

    log.section("2/5 read bronze")
    bronze = {name: read(table) for name, table in reads.items()}
    for name, table in reads.items():
        log.info("bronze table read", table=table)

    log.section("3/5 build the silver tables")
    built = []
    for output in outputs:
        contract = contract_rules.load(os.path.join(contracts_dir(), output.contract_file))
        columns = [p["name"] for p in contract["schema"][0]["properties"]]
        df = S.with_control(output.build(bronze), source=source, run_id=run_id, loaded_at=loaded_at, schema_version=str(contract["version"]))
        built.append((output, contract, df.select(*columns).persist(), output.source_rows(bronze) if output.source_rows else None))
        log.info("silver table built", table=output.table, contract=contract["id"], version=contract["version"], columns=len(columns))

    try:
        parent_frames = {name: read(table) for name, table in (parents(source) if parents else {}).items()}
        return _gate_and_write(built, source, day, run_id, write, record, log, started, parent_frames, what)
    finally:
        for _, _, df, _ in built:
            df.unpersist()


def _gate_and_write(built, source, day, run_id, write, record, log, started, parents, what) -> int:
    log.section("4/5 quality gate")
    checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
    graded = []
    for output, contract, df, source_rows in built:
        checks = contract_rules.checks_of(contract)
        results = quality.run_checks(df, checks, source_rows=source_rows, parents=parents)
        graded.append((output, results))
        for result in results:
            if not result.success:
                log.error("quality check failed", table=output.table, rule=result.check.rule_id, level=result.check.level.upper(),
                          observed=result.observed, expected=result.expected, unexpected_rows=result.unexpected_count)
        log.info("quality gate of a table", table=output.table, checks=len(results), failed=sum(not r.success for r in results),
                 open=not quality.blocked(results))

    def recorded(published: bool) -> None:
        for output, results in graded:
            record(dq.to_rows(results, table_name=output.table, business_date=day, run_id=run_id, source_system=S.SOURCE_SYSTEM[source],
                              published=published, checked_at=checked_at))

    if any(quality.blocked(results) for _, results in graded):
        recorded(published=False)
        log.section("result: failed, nothing written")  # one closed gate stops all: account and account_ext are written together or not at all
        log.error("quality gate closed, nothing written", seconds=round(time.monotonic() - started, 1))
        return 1

    log.section("5/5 write to silver")
    try:
        for output, _, df, _ in built:
            log.info("replacing the table", table=output.table)
            write(df, output.table)
    except Exception:
        recorded(published=False)
        raise
    recorded(published=True)
    log.section("result: finished")
    log.info(f"{what} finished", tables=len(built), seconds=round(time.monotonic() - started, 1))
    return 0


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
        log.error("bronze to silver failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
