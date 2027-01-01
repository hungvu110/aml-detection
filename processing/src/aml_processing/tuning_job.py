"""UC6: the thresholds of the rules on IBM tried against the labels (doc 02, reference/threshold_grid_ibm.yaml). Called by `try_thresholds.py <mode> ibm`.

`try` measures every set on the days before the holdout, and suggests the sets that are best together. `confirm` measures what is in use and what was suggested
on the holdout, once for each rule that is suggested anew. Writes no alert and changes no threshold. Runs as svc-eval. `try` reads no label of the holdout.
"""
import gc
import os
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from aml_governance import contracts as contract_rules
from aml_ingestion.job import contracts_dir
from aml_ingestion.log import Log
from aml_processing import rules as R, silver_static as S, tuning as T
from aml_processing.experiment import DEV, HOLDOUT
from aml_processing.experiment_job import _stop, replace_split
from aml_processing.rules_job import COLUMNS, in_the_log_only
from aml_processing.transaction_job import _gate_and_write

CONTRACT = "gold/threshold_experiment.ibm.odcs.yaml"
RESULT = ("variant string, experiment_id string, split string, rule_id string, param_set_id string, params map<string,double>, eval_start date, eval_end date, is_in_use boolean, "
          "is_suggested boolean, n_alerts bigint, alerts_per_day double, tp bigint, precision double, n_sar_txns_found bigint, n_sar_txns bigint, recall double, n_cases_found bigint, "
          "n_cases bigint, case_recall double, n_cases_only_it bigint")


def tables() -> dict[str, str]:
    return {"transaction": "aml_ibm.silver.transaction", "account_counterparty": "aml_ibm.features.account_counterparty",
            "txn_label": "aml_labels.ibm.txn_label", "threshold_experiment": "aml_ibm.gold.threshold_experiment"}


def run(spark, mode: str, run_id: str, read=None, write=None, record=in_the_log_only, plan: T.Plan | None = None, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started, read = time.monotonic(), read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names, plan = tables(), plan or T.load_plan()
    split = DEV if mode == "try" else HOLDOUT
    period = plan.periods[split]

    log.section("1/6 job")
    log.info("the threshold test started", source=S.IBM, mode=mode, experiment=plan.experiment_id, first_day=period.first, last_day=period.last, run_id=run_id)
    before = [r.asDict() for r in read(names["threshold_experiment"]).select("experiment_id", "split", "rule_id", "param_set_id", "is_in_use", "is_suggested").distinct().collect()]
    mine = [r for r in before if r["experiment_id"] == plan.experiment_id and r["split"] == DEV and r["rule_id"] != T.ALL]
    sets, suggested = plan.sets, None
    if mode == "try" and any(r["split"] == HOLDOUT and r["experiment_id"] == plan.experiment_id for r in before):
        return _stop(log, "this experiment is closed: what was suggested has been measured on the holdout, and must stay as it was")
    if mode == "confirm":
        if not mine:
            return _stop(log, f"experiment {plan.experiment_id} has not been tried yet, so there is nothing to confirm")
        suggested = frozenset((r["rule_id"], r["param_set_id"]) for r in mine if r["is_suggested"])
        # a rule may look at the holdout once. What is in use may be there again, as the measure for the others: when it is kept as it is, nothing about it is chosen
        looked = {r["rule_id"] for r in before if r["split"] == HOLDOUT and r["rule_id"] != T.ALL}
        fresh = {rule_id for rule_id, _ in suggested - plan.in_use}
        if looked and (not plan.keep_in_use or looked & fresh):
            return _stop(log, "the holdout was measured before: a second look would choose the thresholds with it")
        if not fresh:
            return _stop(log, "nothing but what is in use was suggested, so there is nothing to confirm")
        if frozenset((r["rule_id"], r["param_set_id"]) for r in mine if r["is_in_use"]) != plan.in_use:
            return _stop(log, "another version runs now than when the sets were tried: the suggestion would have nothing to be compared with, and the holdout would be used up")
        sets = [s for s in plan.sets if (s.rule_id, s.version) in suggested | plan.in_use]

    log.section("2/6 read silver and the labels")
    first = T.first_needed(plan, split, sets)
    in_reach = F.col("business_date").between(F.lit(first), F.lit(period.last))      # never a day after the period
    in_period = F.col("business_date").between(F.lit(period.first), F.lit(period.last))
    ours = F.split("account_key", r"\|")[1].isin(*plan.variants)
    between = F.col("from_account_key").isNotNull() & F.col("to_account_key").isNotNull() & (F.col("from_account_key") != F.col("to_account_key"))
    bad = read(names["txn_label"]).where(in_reach & F.col("is_sar")).select("txn_id", "business_date", "pattern_id").persist()
    transactions = read(names["transaction"]).where(in_reach & F.col("source_partition").isin(*plan.variants)).select(*COLUMNS)
    # a label does not say which data set it is of, nor who took part: the transaction does. Also what an account sends to itself, which no rule looks at
    of = transactions.select("txn_id", "from_account_key", "to_account_key", F.col("source_partition").alias("variant")).join(F.broadcast(bad), "txn_id").persist()
    laundering = of.select(F.explode(F.array("from_account_key", "to_account_key")).alias("account_key")).where("account_key IS NOT NULL").distinct().persist()
    everything = transactions.where(between)
    ach = T.touching(everything.where(F.col("payment_type") == R.ACH), laundering, plan.one_in).persist()
    seen = T.tried(read(names["account_counterparty"]).where((F.col("first_date") <= F.lit(period.last)) & ours).select("account_key", "cpty_account_key", "direction", "first_date"),
                   laundering, plan.one_in).persist()
    frames = [bad, of, laundering, ach, seen]
    try:
        counts = {r["variant"]: r for r in of.where(in_period).groupBy("variant").agg(F.count("*").alias("n_bad"), F.countDistinct("pattern_id").alias("n_cases")).collect()}
        log.info("read", laundering_accounts=laundering.count(), ach_transfers=ach.count(), pairs=seen.count(), sets=len(sets),
                 **{f"{k}_{v}".replace("-", "_").lower(): counts[v][k] if v in counts else 0 for v in plan.variants for k in ("n_bad", "n_cases")})
        if any(v not in counts or not counts[v]["n_cases"] for v in plan.variants) or not ach.limit(1).count():
            return _stop(log, "a data set has no laundering case or no transfer in the period: every threshold would look the same")
        cases, n_bad = ({v: counts[v][k] for v in plan.variants} for k in ("n_cases", "n_bad"))

        log.section("3/6 try the sets")
        scores: T.Scores = {}
        for rule in sets:
            began = time.monotonic()
            alerts = R.alerts(ach if rule.params.get("ach_only") else everything, seen, [rule], period.first, period.last,
                              only=lambda df: T.tried(df, laundering, plan.one_in))
            for variant, found in T.score(alerts, bad, laundering, plan, period).items():
                scores[(rule.rule_id, rule.version), variant] = found
                if split == DEV:         # of the holdout nothing is said before it is written
                    log.info("set tried", variant=variant, rule=rule.rule_id, params=rule.version, alerts_per_day=f"{found.n_alerts / period.days:.0f}", right=found.tp, late_per_day=f"{found.n_late / min(T.LATE_DAYS, period.days):.0f}",
                             precision=f"{found.tp / found.n_alerts:.3f}" if found.n_alerts else "-", cases=len(found.cases), seconds=f"{time.monotonic() - began:.0f}")
            # Spark removes the files of a shuffle when nobody holds it any more, and Python still does: on 1 Jan 2027, 26 sets left 33 GB behind
            alerts = None
            gc.collect()
            spark.sparkContext._jvm.System.gc()
        if suggested is None:
            suggested = T.chosen(plan, scores, cases)
            for price in T.price_list(plan, scores, cases):
                log.info("price", recall=f"{price.recall:.3f}", **{v.replace("-", "_").lower(): f"{share:.3f}" for v, share in price.by_variant.items()},
                         alerts_per_day=f"{price.per_day:.0f}", precision=f"{price.precision:.3f}", rules=" + ".join(f"{rule_id}({version})" for rule_id, version in price.names))
        rows = T.rows(plan, split, sets, scores, suggested, cases, n_bad)
        contract = contract_rules.load(os.path.join(contracts_dir(), CONTRACT))
        frame = spark.createDataFrame([tuple(row.values()) for row in rows], RESULT)
        built = S.with_control(frame, source=S.IBM, run_id=run_id, loaded_at=datetime.now(timezone.utc).replace(tzinfo=None), schema_version=str(contract["version"])).select(
            *[p["name"] for p in contract["schema"][0]["properties"]]).persist()
        frames.append(built)
        code = _gate_and_write(spark, [(names["threshold_experiment"], contract, built)], S.IBM, str(period.last), period.last, run_id, len(rows), names, read,
                               write or replace_split(plan.experiment_id, split), record, log, started)
        if code == 0:
            _say(log, rows)
        return code
    finally:
        for frame in frames:
            frame.unpersist()


def _say(log: Log, rows: list[dict]) -> None:
    for row in rows:
        if row["is_in_use"] or row["is_suggested"]:
            log.info("in use and suggested" if row["is_in_use"] and row["is_suggested"] else "in use" if row["is_in_use"] else "suggested", variant=row["variant"], rule=row["rule_id"],
                     params=row["param_set_id"], alerts_per_day=f"{row['alerts_per_day']:.0f}", precision=f"{row['precision'] or 0:.4f}", cases=f"{row['n_cases_found']} of {row['n_cases']}",
                     case_recall=f"{row['case_recall']:.4f}", recall=f"{row['recall']:.4f}")
