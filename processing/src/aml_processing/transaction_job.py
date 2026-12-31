"""Bronze to silver for one day of the transactions of one source (doc 03, doc 08 s3).

    bronze_to_silver_transaction.py <source> <business_date> --run-id <id> [--variants HI-Small,HI-Large]

Reads the bronze lines of the day, builds `transaction` and `transaction_ext` (silver) and `txn_label` (aml_labels) from one frame, opens the
quality gate on each of them, and only when every gate is open replaces the day in the three tables. Re-running a day gives the same tables.
Run as the identity svc-pipeline (the DAG and `dags/aml_common/spark_app.py` see to that).

A run replaces the whole day of a table, so for IBM it has to name every variant that the table holds for that day: a run that would erase a
variant it does not name stops before it writes anything.
"""
import argparse
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules, gate as quality, results as dq
from aml_ingestion.file_count import files_for
from aml_ingestion.job import contracts_dir, write_dq
from aml_ingestion.log import Log
from aml_processing import silver_static as S, silver_transaction as T


@dataclass(frozen=True)
class Output:
    table: str
    contract_file: str
    frame: DataFrame


def bronze_tables(source: str) -> dict[str, str]:
    catalog = f"aml_{source}"
    if source == S.AMLGENTEX:
        return {"transactions": f"{catalog}.bronze.tx_log", "alert_models": f"{catalog}.bronze.alert_models", "normal_models": f"{catalog}.bronze.normal_models"}
    if source == S.IBM:
        return {"transactions": f"{catalog}.bronze.trans", "patterns": f"{catalog}.bronze.patterns"}
    raise SystemExit(f"unknown source {source!r}")


# The order of the rows inside each file of a day. The rows of one account side by side compress far better: one IBM day (2022-09-15) of
# silver.transaction in ZSTD is 178 MiB in arrival order and 137 MiB sorted by from_account_key (284 MiB in Snappy before). business_date comes
# first because the writer needs the rows grouped by the partition column: with it as the prefix the writer keeps this order instead of sorting again.
SORT_WITHIN_FILES = {"transaction": ("business_date", "from_account_key")}


def in_file_order(frame: DataFrame, name: str) -> DataFrame:
    order = SORT_WITHIN_FILES.get(name)
    return frame.sortWithinPartitions(*order) if order else frame


def silver_tables(source: str) -> dict[str, str]:
    return {"transaction": f"aml_{source}.silver.transaction", "transaction_ext": f"aml_{source}.silver.transaction_ext",
            "txn_label": f"aml_labels.{source}.txn_label", "account": f"aml_{source}.silver.account"}


def read_day(bronze: dict[str, DataFrame], source: str, day: str, variants: list[str]) -> tuple[DataFrame, object]:
    """(the lines of the day, what the labels need: the pattern lines for IBM, the (alert models, normal models) for AMLGentex)."""
    lines = bronze["transactions"].where(F.col("ingest_date") == F.lit(day).cast("date"))
    if source == S.IBM:
        return lines.where(F.col("variant").isin(variants)), bronze["patterns"].where(F.col("variant").isin(variants))
    return lines, (bronze["alert_models"], bronze["normal_models"])


def build(source: str, lines: DataFrame, lookup, rates: DataFrame) -> dict[str, DataFrame]:
    if source == S.AMLGENTEX:
        base = T.amlgentex_base(lines).persist()
        return {"base": base, "transaction": T.amlgentex_transaction(base, rates), "transaction_ext": T.amlgentex_transaction_ext(base),
                "txn_label": T.amlgentex_txn_label(base, *lookup)}
    base = T.ibm_base(lines, lookup).persist()
    return {"base": base, "transaction": T.ibm_transaction(base, rates), "transaction_ext": T.ibm_transaction_ext(base), "txn_label": T.ibm_txn_label(base)}


def replace_day(df: DataFrame, table: str, day: str) -> None:
    """Replace the day (an overwrite by condition). It never creates, drops or replaces the table (schema_apply creates it).

    The jobs persist their frames, so adaptive execution does not merge the 4 shuffle partitions of FEW_FILES_CONF and an AMLGentex day of a few
    hundred KB came out as 4 files of 50 KB. The file count follows the rows instead (`files_for`). Merging sorted partitions leaves several sorted
    runs in one file, so a table with an order inside its files (SORT_WITHIN_FILES) is sorted again, and only then: a big IBM day keeps its 4
    partitions and is not sorted twice."""
    files = files_for(df.count())
    if files < df.rdd.getNumPartitions():
        df = in_file_order(df.coalesce(files), table.rsplit(".", 1)[-1])
    df.writeTo(table).overwrite(F.expr(f"business_date = DATE'{day}'"))


def variants_in_table(spark, table: str, day: str) -> set[str]:
    rows = spark.table(table).where(F.expr(f"business_date = DATE'{day}'")).select("source_partition").distinct().collect()
    return {r["source_partition"] for r in rows}


def run(spark, source: str, business_date: str, run_id: str, variants: list[str] | None = None, read=None, rates_path: str | None = None,
        write=replace_day, record=write_dq, existing=variants_in_table, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    read = read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    variants = variants or []
    if (source == S.IBM) != bool(variants):
        raise SystemExit("IBM needs --variants, and AMLGentex does not take it")
    names = silver_tables(source)
    day = datetime.strptime(business_date, "%Y-%m-%d").date()
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)

    log.section("1/6 job")
    log.info("bronze to silver started", source=source, business_date=business_date, run_id=run_id, variants=",".join(variants) or "none")
    if source == S.IBM:
        extra = existing(spark, names["transaction"], business_date) - set(variants)
        if extra:
            log.error("the table holds a variant that this run does not name; it would be erased", variants=",".join(sorted(extra)))
            raise SystemExit(f"{names['transaction']} holds {sorted(extra)} for {business_date}: name every variant in --variants")

    log.section("2/6 read bronze")
    lines, lookup = read_day({name: read(table) for name, table in bronze_tables(source).items()}, source, business_date, variants)
    source_rows = lines.count()
    log.info("bronze lines of the day", rows=source_rows)
    rates = T.load_rates(spark, rates_path)

    log.section("3/6 build the silver tables")
    frames = build(source, lines, lookup, rates)
    base = frames.pop("base")
    outputs = []
    try:
        for name, frame in frames.items():
            contract = contract_rules.load(os.path.join(contracts_dir(), f"{'labels' if name == 'txn_label' else 'silver'}/{_contract_name(name, source)}"))
            columns = [p["name"] for p in contract["schema"][0]["properties"]]
            controlled = S.with_control(frame, source=source, run_id=run_id, loaded_at=loaded_at, schema_version=str(contract["version"])).select(*columns)
            built = in_file_order(controlled, name).persist()
            outputs.append((names[name], contract, built))
            log.info("silver table built", table=names[name], contract=contract["id"], version=contract["version"], columns=len(columns))
        return _gate_and_write(spark, outputs, source, business_date, day, run_id, source_rows, names, read, write, record, log, started)
    finally:
        base.unpersist()
        for _, _, built in outputs:
            built.unpersist()


def _contract_name(table: str, source: str) -> str:
    if table == "transaction":
        return "transaction.odcs.yaml"
    return f"{table}.{source}.odcs.yaml"


def _gate_and_write(spark, outputs, source, business_date, day, run_id, source_rows, names, read, write, record, log, started) -> int:
    log.section("4/6 quality gate")
    checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
    parents = {"account": read(names["account"])} if "account" in names else {}      # a table of totals has no account to look up
    graded = []
    for table, contract, built in outputs:
        results = quality.run_checks(built, contract_rules.checks_of(contract), source_rows=source_rows, parents=parents)
        graded.append((table, results))
        for result in results:
            if not result.success:
                log.error("quality check failed", table=table, rule=result.check.rule_id, level=result.check.level.upper(), observed=result.observed,
                          expected=result.expected, unexpected_rows=result.unexpected_count)
        log.info("quality gate of a table", table=table, checks=len(results), failed=sum(not r.success for r in results), open=not quality.blocked(results))

    def recorded(published: bool) -> None:
        for table, results in graded:
            record(dq.to_rows(results, table_name=table, business_date=day, run_id=run_id, source_system=S.SOURCE_SYSTEM[source], published=published,
                              checked_at=checked_at))

    if any(quality.blocked(results) for _, results in graded):
        recorded(published=False)
        log.section("result: failed, nothing written")
        log.error("quality gate closed, nothing written", seconds=round(time.monotonic() - started, 1))
        return 1

    log.section("5/6 write to silver and labels")
    try:
        for table, _, built in outputs:
            log.info("replacing the day", table=table, business_date=business_date)
            write(built, table, business_date)
    except Exception:
        recorded(published=False)
        raise
    recorded(published=True)
    log.section("6/6 result: finished")
    log.info("bronze to silver finished", tables=len(outputs), rows=source_rows, seconds=round(time.monotonic() - started, 1))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", choices=[S.AMLGENTEX, S.IBM])
    parser.add_argument("business_date")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--variants", default="")
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.source, args.business_date, args.run_id, [v for v in args.variants.split(",") if v], log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("bronze to silver failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
