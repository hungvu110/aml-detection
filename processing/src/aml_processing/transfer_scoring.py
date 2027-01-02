"""The champion of MLflow on one day of ACH transfers of IBM: features to alerts that nobody works on (documents 07 and 08).

    score_transfers.py <YYYY-MM-DD> --run-id <id> --mlflow <address>

Takes the version that has the alias `champion`, and stops when its file is not the one that was registered. Scores every ACH transfer of the day in
`features.ach_transfer_daily`, points at as many of the highest as the model was judged with, and replaces the alerts of the model on that day in `gold.alert_raw`: one for
each sender, detector ML, and always `is_shadow`. That is no setting: the model did not pass its look at the holdout (reference/transfer_model.yaml), and an alert that
counts needs another decision and a change of this file.

Runs as svc-detect, which cannot read a label (doc 06 s4.2), nor `model_gov`: that the champion was validated is what the DAG model_promote checked. The order of the
transfers is that of the trial (`best_first`, with scores of 32 bits), so that the same day has the same best transfers.
"""
import argparse
import os
import time
from datetime import date, datetime, timezone

import numpy as np
from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir
from aml_ingestion.log import Log
from aml_processing import mlflow_runs, silver_static as S, transfer_model as M
from aml_processing.rules_job import CONTRACT, in_the_log_only, replace_alerts
from aml_processing.transaction_job import _gate_and_write

MODEL, DETECTOR = "transfer_model", "ML"
BEST = "txn_id string, score double, rank int"


def tables() -> dict[str, str]:
    return {"ach_transfer_daily": "aml_ibm.features.ach_transfer_daily", "account": "aml_ibm.silver.account", "alert_raw": "aml_ibm.gold.alert_raw"}


def best_transfers(rows, model, per_day: int) -> list[tuple[str, float, int]]:
    """(transfer, score, rank) of the highest of a pandas frame, the best first."""
    ids, score = rows["txn_id"].to_numpy(dtype=str), model.predict(M.matrix(rows, model.feature_name())).astype(np.float32)
    return [(str(ids[i]), float(score[i]), rank) for rank, i in enumerate(M.best_first(score, ids)[:per_day], 1)]


def alerts(transfers: DataFrame, best: DataFrame, version: str, per_day: int) -> DataFrame:
    """One alert for each sender of the best transfers, without the control columns. The id follows from the model, its version, the account and the day."""
    one = (transfers.join(F.broadcast(best), "txn_id").groupBy(F.col("from_account_key").alias("account_key"), "business_date")
           .agg(F.max("score").alias("score"), F.min("rank").cast("double").alias("rank"), F.count("*").cast("double").alias("transfers"), F.round(F.sum("amount"), 2).alias("amount"),
                F.sort_array(F.collect_list(F.struct("rank", "txn_id"))).alias("pointed")))
    return one.select(
        F.substring(F.sha2(F.concat_ws("|", F.lit(DETECTOR), F.lit(MODEL), F.lit(version), "account_key", F.col("business_date").cast("string")), 256), 1, 32).alias("alert_id"),
        "business_date", "account_key", F.lit(DETECTOR).alias("detector"), F.lit(MODEL).alias("rule_id"), F.lit(version).alias("rule_version"), F.lit(None).cast("string").alias("variant"),
        F.create_map(*[part for name in ("score", "rank", "transfers", "amount") for part in (F.lit(name), F.col(name))]).alias("observed_value"),
        F.create_map(F.lit("transfers_per_day"), F.lit(float(per_day))).alias("threshold"), F.col("pointed.txn_id").alias("txn_ids"), F.lit(True).alias("is_shadow"))


def _stop(log: Log, why: str) -> int:
    log.section("result: failed, nothing written")
    log.error(why)
    return 1


def run(spark, when: str, run_id: str, mlflow: mlflow_runs.Mlflow, read=None, write=None, record=in_the_log_only, log: Log | None = None) -> int:
    import lightgbm

    log = log or Log(spark, name="aml.processing")
    started, read, day, names = time.monotonic(), read or spark.table, date.fromisoformat(when), tables()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")

    log.section("1/6 the champion")
    champion = mlflow.champion(MODEL)
    model, per_day, variants = lightgbm.Booster(model_str=champion.text.decode()), champion.manifest["transfers_per_day"], tuple(champion.manifest["variants"])
    log.info("scoring started", day=day, run_id=run_id, version=champion.version, model_sha256=champion.manifest["model_sha256"], transfers_per_day=per_day, variants=",".join(variants))
    if unknown := set(model.feature_name()) - set(M.STORED):
        return _stop(log, f"the model wants features that the table does not have: {', '.join(sorted(unknown))}")
    if day <= date.fromisoformat(champion.manifest["learnt_from"]["last_day"]):
        return _stop(log, f"the model learnt from the days until {champion.manifest['learnt_from']['last_day']}: on them it would know the answers again")

    log.section("2/6 read the transfers of the day")
    transfers = read(names["ach_transfer_daily"]).where((F.col("business_date") == F.lit(day)) & F.col("variant").isin(*variants)).persist()
    try:
        if gone := M.missing_days(transfers, variants, day, day):
            return _stop(log, f"{', '.join(v for v, _ in gone)}: no transfer on {day}. The features of that month were not made, and an empty answer would look like a quiet day")
        rows = transfers.select("txn_id", *model.feature_name()).toPandas()

        log.section("3/6 score them")
        best = best_transfers(rows, model, per_day)
        contract = contract_rules.load(os.path.join(contracts_dir(), CONTRACT))
        columns = [p["name"] for p in contract["schema"][0]["properties"]]
        found = alerts(transfers, spark.createDataFrame(best, BEST), champion.version, per_day)
        built = S.with_control(found, source=S.IBM, run_id=run_id, loaded_at=datetime.now(timezone.utc).replace(tzinfo=None), schema_version=str(contract["version"])).select(*columns).persist()
        try:
            of_rules = read(names["alert_raw"]).where((F.col("business_date") == F.lit(day)) & (F.col("detector") == "RULE") & ~F.col("is_shadow")).select("account_key").distinct()
            log.info("scored", transfers=len(rows), pointed_at=len(best), lowest_score=f"{best[-1][1]:.4f}", alerts=built.count(),
                     **{f"alerts_{r[0]}".replace("-", "_").lower(): r[1] for r in built.groupBy(F.split("account_key", r"\|")[1]).count().collect()})
            if by_rules := of_rules.count():
                log.info("beside the rules in use", accounts_of_the_rules=by_rules, in_both=built.join(of_rules, "account_key", "left_semi").count())
            else:
                log.info("the rules have no alert on this day: they did not run yet, and there is nothing to compare with")
            return _gate_and_write(spark, [(names["alert_raw"], contract, built)], S.IBM, when, day, run_id, len(rows), names, read, write or replace_alerts(day, day, DETECTOR), record, log, started)
        finally:
            built.unpersist()
    finally:
        transfers.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("day")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--mlflow", required=True, help="the address of MLflow inside the cluster")
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.day, args.run_id, mlflow_runs.Mlflow(args.mlflow), log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the scoring failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
