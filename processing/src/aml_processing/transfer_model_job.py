"""UC6, step 2 of the model of IBM: train it on the ACH transfers and say what it is worth beside the rules (reference/transfer_model.yaml).

    train_transfer_model.py --run-id <id>

Reads `features.ach_transfer_daily` and `aml_labels.ibm.txn_label`, trains one model on the days of `train`, scores every ACH transfer of `validation`, and logs the
price of recall: the rules in use alone, and with so many of the best transfers of each day. Writes no table and no model: this is the trial that says whether the
model is worth a table, an alert and the approval of document 07. It reads no label of the holdout. Runs as svc-mlops, and its log holds totals only.

The rules are run here on the transfers of the feature table, because svc-mlops reads neither silver nor the alerts. Every rule that looks at ACH only can be: they
need nothing else, but for the minute of a transfer, which the table gives as an hour. R4 looks at other payments too and is left out.
"""
import argparse
import time
from datetime import timedelta

import numpy as np
from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_ingestion.log import Log
from aml_processing import rules as R, transfer_model as M


def tables() -> dict[str, str]:
    return {"ach_transfer_daily": "aml_ibm.features.ach_transfer_daily", "account_counterparty": "aml_ibm.features.account_counterparty", "txn_label": "aml_labels.ibm.txn_label"}


def as_transactions(features: DataFrame) -> DataFrame:
    """The rows as the rules want them."""
    at = (F.unix_timestamp(F.col("business_date").cast("timestamp")) + F.col("hour_of_day") * 3600).cast("timestamp")
    return features.select("txn_id", "business_date", at.alias("txn_ts"), F.col("variant").alias("source_partition"), "from_account_key", "to_account_key",
                           F.col("amount").alias("amount_base"), F.lit(R.ACH).alias("payment_type"))


def _stop(log: Log, why: str) -> int:
    log.section("result: failed")
    log.error(why)
    return 1


def run(spark, run_id: str, read=None, setup: M.Setup | None = None, rules: list[R.Rule] | None = None, log: Log | None = None, said: list | None = None) -> int:
    """`said` takes the steps, for the tests."""
    log = log or Log(spark, name="aml.processing")
    started, read = time.monotonic(), read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    names, setup = tables(), setup or M.load_setup()
    rules = [r for r in rules or R.load_rules("IBM") if r.params.get("ach_only") and not r.is_shadow]
    days, first, last = setup.validation.days, setup.validation.first, setup.validation.last
    history_from = first - timedelta(days=R.lookback_days(rules))

    log.section("1/5 job")
    log.info("the trial of the transfer model started", run_id=run_id, learns=f"{setup.train.first}..{setup.train.last}", judged=f"{setup.validation.first}..{setup.validation.last}",
             rules=",".join(f"{r.rule_id}v{r.version}" for r in rules))
    ours = F.col("variant").isin(*setup.variants)
    features = read(names["ach_transfer_daily"]).where(ours)
    labels = read(names["txn_label"]).where(F.col("business_date").between(F.lit(min(setup.train.first, history_from)), F.lit(last)) & F.col("is_sar"))
    labels = labels.select("txn_id", "is_sar", "pattern_id").persist()
    labelled = M.with_labels(features, labels, setup.held_one_in)
    try:
        if gone := M.missing_days(features, setup.variants, min(setup.train.first, history_from), last):
            return _stop(log, f"{len(gone)} days of a data set have no transfer, the first is {gone[0][1]} of {gone[0][0]}: the features of that month were not made")
        log.section("2/5 train")
        rows = M.training_rows(labelled, setup).toPandas()
        bad = int(rows["is_sar"].sum())
        if not bad or bad == len(rows):
            return _stop(log, f"{bad} of the {len(rows)} transfers to learn from are laundering: there is nothing to tell apart")
        model = M.fit(rows, setup)
        log.info("trained", transfers=len(rows), laundering=bad, rounds=setup.rounds, seconds=f"{time.monotonic() - started:.0f}")
        gain = sorted(zip(model.feature_importance("gain"), M.FEATURES), reverse=True)
        whole = sum(g for g, _ in gain) or 1
        log.info("what it looks at", **{name: f"{g / whole:.3f}" for g, name in gain[:12]})
        del rows

        log.section("3/5 run the rules on the same days")
        history = as_transactions(features.where(F.col("business_date").between(F.lit(history_from), F.lit(last))))
        alerts = R.alerts(history, read(names["account_counterparty"]).where(F.split("account_key", r"\|")[1].isin(*setup.variants)), rules, first, last).select("account_key", "business_date", "txn_ids").persist()
        raised = {(r["account_key"], r["business_date"]) for r in alerts.select("account_key", "business_date").distinct().collect()}
        pointed = alerts.select(F.split("account_key", r"\|")[1].alias("variant"), F.explode("txn_ids").alias("txn_id")).join(F.broadcast(labels), "txn_id").where("pattern_id IS NOT NULL")
        rule_cases: dict[str, set] = {v: set() for v in setup.variants}
        for r in pointed.select("variant", "pattern_id").distinct().collect():
            rule_cases[r["variant"]].add(r["pattern_id"])
        alerts.unpersist()

        log.section("4/5 score the transfers")
        kept, truth, scores, learnt, held = {}, [], [], [], {v: set() for v in setup.variants}
        for n in range(days):
            day = first + timedelta(days=n)
            one = (labelled.where(F.col("business_date") == F.lit(day)).select("txn_id", "variant", "from_account_key", *M.FEATURES, "is_sar", "pattern_id", "is_held").toPandas())
            score = model.predict(M.matrix(one)).astype(np.float32)
            known = (one["is_sar"] & one["pattern_id"].notna() & ~one["is_held"]).to_numpy(dtype=bool)
            truth.append(one["is_sar"].to_numpy(dtype=bool))
            scores.append(score)
            learnt.append(known)
            for variant, case in one.loc[one["is_held"], ["variant", "pattern_id"]].drop_duplicates().itertuples(index=False):
                held[variant].add(case)
            best = M.best_first(score, one["txn_id"].to_numpy(dtype=str))[:max(setup.transfers_per_day)]
            top = one.iloc[best]
            kept[day] = [M.Scored(variant, sender, bool(bad), case if isinstance(case, str) else None, bool(was))
                         for variant, sender, bad, case, was in zip(top["variant"], top["from_account_key"], top["is_sar"], top["pattern_id"], known[best])]
        if not all(held.values()):
            return _stop(log, "a data set has no held case in the days that are judged: its recall would be a guess")
        everything, score, unseen = np.concatenate(truth), np.concatenate(scores), ~np.concatenate(learnt)
        log.info("scored", transfers=len(everything), laundering=int(everything.sum()), share=f"{everything.mean():.5f}", average_precision=f"{M.average_precision(everything, score):.3f}",
                 average_precision_unseen=f"{M.average_precision(everything[unseen], score[unseen]):.3f}",
                 **{f"held_cases_{v}".replace("-", "_").lower(): len(held[v]) for v in setup.variants})

        log.section("5/5 the price of recall")
        alone = {v: len(rule_cases[v] & held[v]) / len(held[v]) for v in setup.variants}
        log.info("rules alone", alerts_per_day=f"{len(raised) / days:.0f}", **{v.replace("-", "_").lower(): f"{share:.3f}" for v, share in alone.items()})
        for step in M.steps(kept, raised, rule_cases, held, setup):
            if said is not None:
                said.append(step)
            log.info("with the model", transfers_per_day=step.transfers_per_day, alerts_per_day=f"{len(raised) / days + step.new_alerts_per_day:.0f}", right_transfers=f"{step.right:.3f}", right_unseen=f"{step.right_unseen:.3f}",
                     **{v.replace("-", "_").lower(): f"{share:.3f}" for v, share in step.recall.items()}, **{f"model_alone_{v}".replace("-", "_").lower(): f"{share:.3f}" for v, share in step.recall_of_model.items()})
        log.section("result: finished")
        log.info("the trial finished", seconds=f"{time.monotonic() - started:.0f}")
        return 0
    finally:
        labels.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the trial of the transfer model failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
