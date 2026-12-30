"""UC4: silver to the graph patterns and their alerts, for one month or one day of one source (doc 02, doc 03 `gold.graph_pattern_hit`).

    detect_graph.py <source> <YYYY-MM or YYYY-MM-DD> --run-id <id>

Reads the edges `silver.account_edge_daily` and the transactions behind them, looks for the patterns of reference/graph_patterns.yaml, opens the quality
gate, and replaces the hits of the period and the alerts of UC4 in `gold.alert_raw`. The alerts of the other detectors are left alone. The two tables are
written one after the other: a run that stops between them is repaired by running the period again, which gives the same ids.

Runs as svc-detect after the rules of UC3, never beside them: both write `alert_raw`, and Delta on S3 has room for one writer at a time. The results of the
gate are in the log of the job, as for the rules.
"""
import argparse
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir
from aml_ingestion.log import Log
from aml_processing import graph as G, silver_static as S
from aml_processing.rules import lookback_days
from aml_processing.rules_job import in_the_log_only, period, replace_alerts
from aml_processing.transaction_job import _gate_and_write

HIT_CONTRACT, ALERT_CONTRACT = "gold/graph_pattern_hit.odcs.yaml", "gold/alert_raw.odcs.yaml"


def tables(source: str) -> dict[str, str]:
    if source != S.AMLGENTEX:      # IBM comes with its own thresholds, and a cap on the accounts with thousands of counterparties
        raise SystemExit(f"there is no pattern for the source {source!r} yet")
    return {"transaction": f"aml_{source}.silver.transaction", "account": f"aml_{source}.silver.account",
            "account_edge_daily": f"aml_{source}.silver.account_edge_daily", "graph_pattern_hit": f"aml_{source}.gold.graph_pattern_hit",
            "alert_raw": f"aml_{source}.gold.alert_raw"}


def replace_found(first, last):
    """A writer for both tables: the alerts of UC4 of the period, or the hits of the period."""
    alerts = replace_alerts(first, last, "GRAPH")

    def write(df, table: str, day: str) -> None:
        if table.endswith(".alert_raw"):
            alerts(df, table, day)
        else:
            df.coalesce(1).writeTo(table).overwrite(F.expr(f"business_date BETWEEN DATE'{first}' AND DATE'{last}'"))
    return write


def run(spark, source: str, when: str, run_id: str, read=None, write=None, record=in_the_log_only, patterns_path: str | None = None, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    read = read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names = tables(source)
    first, last = period(when)
    patterns = G.load_patterns(S.SOURCE_SYSTEM[source], patterns_path)
    start = first - timedelta(days=lookback_days(patterns))

    log.section("1/6 job")
    log.info("the graph patterns started", source=source, first_day=first, last_day=last, run_id=run_id,
             patterns=",".join(f"{p.rule_id}v{p.version}" for p in patterns))
    log.section("2/6 read the edges")
    in_reach = F.col("business_date").between(F.lit(start), F.lit(last))
    edges = read(names["account_edge_daily"]).where(in_reach).persist()
    frames = [edges]
    try:
        edge_rows = edges.where(F.col("business_date") >= F.lit(first)).count()       # not the days before it, or a period that is not loaded would pass
        log.info("edges of the period", first_day=first, rows=edge_rows, windows_reach_back_to=start)
        if not edge_rows:
            log.section("result: failed, nothing written")
            log.error("no edge in the period: silver is not loaded, and an empty answer would look like a quiet month")
            return 1
        log.section("3/6 look for the patterns")
        found = G.found(read(names["transaction"]).where(in_reach), edges, patterns, first, last).persist()
        frames.append(found)
        loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
        outputs = []
        for table, path, frame in (("graph_pattern_hit", HIT_CONTRACT, found), ("alert_raw", ALERT_CONTRACT, G.alerts(found))):
            contract = contract_rules.load(os.path.join(contracts_dir(), path))
            built = S.with_control(frame, source=source, run_id=run_id, loaded_at=loaded_at, schema_version=str(contract["version"])).select(
                *[p["name"] for p in contract["schema"][0]["properties"]])
            outputs.append((names[table], contract, built))
        counts = {(r["pattern_type"], r["pattern_version"]): r["hits"] for r in found.groupBy("pattern_type", "pattern_version").agg(F.count("*").alias("hits")).collect()}
        for pattern in patterns:
            log.info("pattern looked for", pattern=pattern.rule_id, version=pattern.version, shadow=pattern.is_shadow, hits=counts.get((pattern.rule_id, pattern.version), 0))
        return _gate_and_write(spark, outputs, source, str(last), last, run_id, edge_rows, names, read, write or replace_found(first, last), record, log, started)
    finally:
        for frame in frames:
            frame.unpersist()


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
        log.error("the graph patterns failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
