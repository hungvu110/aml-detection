"""UC6: the thresholds of UC3 and UC4 tried against the labels (doc 02, doc 03 `gold.threshold_experiment`).

    try_thresholds.py try <source> --run-id <id>          every set of reference/threshold_grid.yaml, on the days before the holdout
    try_thresholds.py confirm <source> --run-id <id>      the version in use and the suggested set of each rule, on the holdout; once

IBM has a test of its own, tuning_job.py: this file is AMLGentex, and only the command is the same for both.

Writes no alert. It runs as svc-eval, which reads silver and the labels and writes only totals (class C6), so nothing can come back to the detection but a
threshold that a person has approved. `try` reads no label of the holdout. The results of the gate are in the log of the job.
"""
import argparse
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir
from aml_ingestion.log import Log
from aml_processing import experiment as E, silver_static as S
from aml_processing.rules import lookback_days
from aml_processing.rules_job import in_the_log_only
from aml_processing.transaction_job import _gate_and_write

CONTRACT = "gold/threshold_experiment.odcs.yaml"
RESULT = ("experiment_id string, split string, rule_id string, param_set_id string, params map<string,double>, eval_start date, eval_end date, is_in_use boolean, "
          "is_suggested boolean, n_alerts bigint, alerts_per_day double, tp bigint, precision double, n_flagged_txns bigint, n_sar_txns_found bigint, n_sar_txns bigint, "
          "recall double, n_cases_found bigint, n_cases bigint, case_recall double, n_cases_only_it bigint")


def tables(source: str) -> dict[str, str]:
    if source != S.AMLGENTEX:
        raise SystemExit(f"the source {source!r} is not tried here")
    return {"transaction": f"aml_{source}.silver.transaction", "account_edge_daily": f"aml_{source}.silver.account_edge_daily",
            "account_counterparty": f"aml_{source}.features.account_counterparty", "txn_label": f"aml_labels.{source}.txn_label",
            "laundering_pattern": f"aml_labels.{source}.laundering_pattern", "threshold_experiment": f"aml_{source}.gold.threshold_experiment"}


def replace_split(experiment_id: str, split: str):
    def write(df: DataFrame, table: str, day: str) -> None:
        df.coalesce(1).writeTo(table).overwrite(F.expr(f"experiment_id = '{experiment_id}' AND split = '{split}'"))
    return write


def _stop(log: Log, why: str) -> int:
    log.section("result: failed, nothing written")
    log.error(why)
    return 1


def run(spark, mode: str, source: str, run_id: str, read=None, write=None, record=in_the_log_only, grid: E.Grid | None = None, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started, read = time.monotonic(), read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names, grid = tables(source), grid or E.load_grid()
    if grid.source_system != S.SOURCE_SYSTEM[source]:
        raise SystemExit(f"the grid is for {grid.source_system}")
    split = E.DEV if mode == "try" else E.HOLDOUT
    period = grid.periods[split]

    log.section("1/6 job")
    log.info("the threshold test started", source=source, mode=mode, experiment=grid.experiment_id, first_day=period.first, last_day=period.last, run_id=run_id)
    sets, chosen = grid.sets, None
    before = [r.asDict() for r in read(names["threshold_experiment"]).select("experiment_id", "split", "rule_id", "param_set_id", "is_in_use", "is_suggested").collect()]
    mine = [r for r in before if r["experiment_id"] == grid.experiment_id]

    def marked(column: str) -> frozenset[tuple[str, str]]:
        return frozenset((r["rule_id"], r["param_set_id"]) for r in mine if r["split"] == E.DEV and r[column])

    if mode == "try" and any(r["split"] == E.HOLDOUT for r in mine):
        return _stop(log, "this experiment is closed: what was suggested has been measured on the holdout, and must stay as it was")
    if mode == "confirm":
        if any(r["split"] == E.HOLDOUT for r in before):
            return _stop(log, "the holdout was measured before: a second look would choose the thresholds with it")
        chosen = marked("is_suggested")
        if not chosen:
            return _stop(log, f"experiment {grid.experiment_id} has not been tried yet, so there is nothing to confirm")
        if marked("is_in_use") != grid.in_use:
            return _stop(log, "another version runs now than when the sets were tried: the suggestion would have nothing to be compared with, and the holdout would be used up")
        sets = [s for s in grid.sets if (s.rule_id, s.version) in chosen | grid.in_use]

    log.section("2/6 read silver and the labels")
    in_reach = F.col("business_date").between(F.lit(period.first - timedelta(days=lookback_days(sets))), F.lit(period.last))      # never a day after the period
    in_period = F.col("business_date").between(F.lit(period.first), F.lit(period.last))
    between = F.col("from_account_key").isNotNull() & F.col("to_account_key").isNotNull() & (F.col("from_account_key") != F.col("to_account_key"))
    transaction = read(names["transaction"]).where(in_reach & between).persist()
    edges = read(names["account_edge_daily"]).where(in_reach).persist()
    seen = read(names["account_counterparty"]).where(F.col("first_date") <= F.lit(period.last)).persist()
    labels = read(names["txn_label"]).where(in_reach).select("txn_id", "business_date", "is_sar", "pattern_id").persist()
    frames = [transaction, edges, seen, labels]
    try:
        n_sar_txns = labels.where(in_period & F.col("is_sar")).count()
        began = F.col("first_date").between(F.lit(period.first), F.lit(period.last))
        cases = frozenset(r[0] for r in read(names["laundering_pattern"]).where(began).select("pattern_id").distinct().collect())
        n_transfers = transaction.where(in_period).count()
        log.info("read", transfers=n_transfers, laundering_transactions=n_sar_txns, cases=len(cases), sets=len(sets))
        if not (n_transfers and n_sar_txns and cases):
            return _stop(log, "no transfer or no laundering in the period: every threshold would look the same")
        log.section("3/6 try the sets")
        scores: dict[tuple[str, str], E.Score] = {}
        for rule in sets:
            scores[rule.rule_id, rule.version] = found = E.score(E.alerts_of(rule, transaction, edges, seen, period), labels, period)
            if split == E.DEV:         # of the holdout nothing is said before it is written: numbers that somebody read and no table remembers could be asked for again
                log.info("set tried", rule=rule.rule_id, params=rule.version, alerts=found.n_alerts, right=found.tp, cases=len(found.cases & cases))
            if found.unlabelled:
                return _stop(log, f"{found.unlabelled} transactions of the alerts have no label: a wrong alert and an unknown one would look the same")
        chosen = chosen or E.suggested(scores, grid.in_use, cases)
        rows = E.rows(grid, split, sets, scores, chosen, cases, n_sar_txns)
        contract = contract_rules.load(os.path.join(contracts_dir(), CONTRACT))
        frame = spark.createDataFrame([tuple(row.values()) for row in rows], RESULT)
        built = S.with_control(frame, source=source, run_id=run_id, loaded_at=datetime.now(timezone.utc).replace(tzinfo=None), schema_version=str(contract["version"])).select(
            *[p["name"] for p in contract["schema"][0]["properties"]]).persist()
        frames.append(built)
        code = _gate_and_write(spark, [(names["threshold_experiment"], contract, built)], source, str(period.last), period.last, run_id, len(rows), names, read,
                               write or replace_split(grid.experiment_id, split), record, log, started)
        if code == 0:
            _say(log, rows)
        return code
    finally:
        for frame in frames:
            frame.unpersist()


def _say(log: Log, rows: list[dict]) -> None:
    for row in rows:
        if row["is_in_use"] or row["is_suggested"]:
            log.info("in use and suggested" if row["is_in_use"] and row["is_suggested"] else "in use" if row["is_in_use"] else "suggested", rule=row["rule_id"],
                     params=row["param_set_id"], alerts=row["n_alerts"], right=row["tp"], precision=f"{row['precision'] or 0:.4f}", cases=f"{row['n_cases_found']} of {row['n_cases']}",
                     only_it=row["n_cases_only_it"], recall=f"{row['recall']:.4f}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("mode", choices=["try", "confirm"])
    parser.add_argument("source", choices=[S.AMLGENTEX, S.IBM])
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        if args.source == S.IBM:
            from aml_processing import tuning_job      # which imports this file
            return tuning_job.run(spark, args.mode, args.run_id, log=log)
        return run(spark, args.mode, args.source, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the threshold test failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
