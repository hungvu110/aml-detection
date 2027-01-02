"""UC6, step 2 of the model of IBM: train it on the ACH transfers and say what it is worth beside the rules (reference/transfer_model.yaml).

    train_transfer_model.py try --run-id <id>             trained on `train`, judged on `validation`
    train_transfer_model.py confirm --run-id <id>         what `final` says, judged on the holdout, once
    train_transfer_model.py release --run-id <id> --mlflow <address>      what `final` says, trained for the approval (transfer_release.py)

Reads `features.ach_transfer_daily` and `aml_labels.ibm.txn_label`, trains one model on the days of `train`, scores every ACH transfer of `validation`, and logs the
price of recall: the rules in use alone, and with so many of the best transfers of each day. Writes no table and no model: this is the trial that says whether the
model is worth a table, an alert and the approval of document 07. `try` reads no label of the holdout. `confirm` refuses when `looked_at` of the file has a day: no
table says that it ran, so the file must, and the pull request after the look writes it. Runs as svc-mlops, and its log holds totals only.

In both modes the model leaves out what `final` drops. `try` also divides the number of `final` between the data sets in the ways of `splits`, each with its own list of best transfers, and names the best of them. And it
sorts the cases that it was kept from by what they look like, to see which are missed (transfer_missed.py).

Then it asks whether the model learns the pattern or the answers: how much better it is on the days it learnt from, whether it finds the cases it was kept from as well
as those it knows, what it does for accounts that it never saw launder, whether it fades from day to day, and what changes in `checks` do to it.

The rules are run here on the transfers of the feature table, because svc-mlops reads neither silver nor the alerts. Every rule that looks at ACH only can be: they
need nothing else, but for the minute of a transfer, which the table gives as an hour. R4 looks at other payments too and is left out.
"""
import argparse
import dataclasses
import time
from datetime import timedelta

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_ingestion.log import Log
from aml_processing import mlflow_runs, rules as R, transfer_missed as X, transfer_model as M, transfer_release


def tables() -> dict[str, str]:
    return {"ach_transfer_daily": "aml_ibm.features.ach_transfer_daily", "account_counterparty": "aml_ibm.features.account_counterparty", "txn_label": "aml_labels.ibm.txn_label"}


def as_transactions(features: DataFrame) -> DataFrame:
    """The rows as the rules want them."""
    at = (F.unix_timestamp(F.col("business_date").cast("timestamp")) + F.col("hour_of_day") * 3600).cast("timestamp")
    return features.select("txn_id", "business_date", at.alias("txn_ts"), F.col("variant").alias("source_partition"), "from_account_key", "to_account_key",
                           F.col("amount").alias("amount_base"), F.lit(R.ACH).alias("payment_type"))


def _named(shares: dict[str, float], before: str = "") -> dict[str, str]:
    """Data set -> share, as the log wants them."""
    return {f"{before}{v}".replace("-", "_").lower(): f"{share:.3f}" for v, share in shares.items()}


def _counted(numbers: dict[str, int], before: str) -> dict[str, int]:
    return {f"{before}{v}".replace("-", "_").lower(): n for v, n in numbers.items()}


def _stop(log: Log, why: str) -> int:
    log.section("result: failed")
    log.error(why)
    return 1


def _scored(one, rows: np.ndarray, was_learnt: np.ndarray) -> list[M.Scored]:
    top = one.iloc[rows]
    return [M.Scored(variant, sender, bool(bad), case if isinstance(case, str) else None, bool(was))
            for variant, sender, bad, case, was in zip(top["variant"], top["from_account_key"], top["is_sar"], top["pattern_id"], was_learnt[rows])]


def run(spark, mode: str, run_id: str, read=None, setup: M.Setup | None = None, rules: list[R.Rule] | None = None, log: Log | None = None, said: dict | None = None) -> int:
    """`said` takes the results, for the tests."""
    said = {} if said is None else said
    log = log or Log(spark, name="aml.processing")
    started, read = time.monotonic(), read or spark.table
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    names, setup = tables(), setup or M.load_setup()
    is_last_look, final = mode == "confirm", setup.final
    if is_last_look:
        if final.looked_at:
            return _stop(log, f"the holdout was looked at on {final.looked_at}: a second look would choose the model with it")
        setup = M.for_the_holdout(setup)
    rules = [r for r in rules or R.load_rules("IBM") if r.params.get("ach_only") and not r.is_shadow]
    if gone := set(final.beside) - {r.rule_id for r in rules}:
        return _stop(log, f"{', '.join(sorted(gone))} should stand beside the model and is not a rule in use: the answer would be that of another set")
    days, first, last = setup.validation.days, setup.validation.first, setup.validation.last
    history_from = first - timedelta(days=R.lookback_days(rules))

    log.section("1/5 job")
    log.info("the trial of the transfer model started", mode=mode, run_id=run_id, learns=f"{setup.train.first}..{setup.train.last}", judged=f"{setup.validation.first}..{setup.validation.last}",
             rules=",".join(f"{r.rule_id}v{r.version}" for r in rules))
    ours = F.col("variant").isin(*setup.variants)
    features = read(names["ach_transfer_daily"]).where(ours)
    labels = read(names["txn_label"]).where(F.col("business_date").between(F.lit(min(setup.train.first, history_from)), F.lit(last)) & F.col("is_sar"))
    labels = labels.select("txn_id", "is_sar", "pattern_id", "typology").persist()
    labelled = M.with_labels(features, labels, setup.held_one_in)
    pairs = M.pair_history(features, setup.train.first, last).persist()          # read for the training rows and again for each day that is judged
    try:
        if gone := M.missing_days(features, setup.variants, min(setup.train.first - timedelta(days=M.BEFORE_DAYS), history_from), last):
            return _stop(log, f"{len(gone)} days of a data set have no transfer, the first is {gone[0][1]} of {gone[0][0]}: the features of that month were not made")
        log.section("2/5 train")
        rows = M.training_rows(labelled, setup, pairs).toPandas()
        bad = int(rows["is_sar"].sum())
        if not bad or bad == len(rows):
            return _stop(log, f"{bad} of the {len(rows)} transfers to learn from are laundering: there is nothing to tell apart")
        models = {"model": M.Check(drop=final.drop), **{name: dataclasses.replace(check, drop=final.drop + check.drop) for name, check in setup.checks.items()}}
        fitted = {name: M.fit(rows, setup, check) for name, check in models.items()}
        model = fitted["model"]
        ap_learnt = M.average_precision(rows["is_sar"].to_numpy(dtype=bool), model.predict(M.matrix(rows, models["model"].features)), rows["weight"].to_numpy())
        log.info("trained", transfers=len(rows), laundering=bad, features=model.num_feature(), rounds=setup.rounds, seconds=f"{time.monotonic() - started:.0f}")
        gain = sorted(zip(model.feature_importance("gain"), model.feature_name()), reverse=True)
        whole = sum(g for g, _ in gain) or 1
        log.info("what it looks at", **{name: f"{g / whole:.3f}" for g, name in gain[:12]})
        del rows
        known = labelled.where(F.col("business_date").between(F.lit(setup.train.first), F.lit(setup.train.last)) & F.col("is_sar") & ~F.col("is_held"))
        learnt_from = {r["pattern_id"] for r in known.where("pattern_id IS NOT NULL").select("pattern_id").distinct().collect()}
        launderers = {r[0] for r in known.select(F.explode(F.array("from_account_key", "to_account_key"))).distinct().collect()}

        log.section("3/5 run the rules on the same days")
        history = as_transactions(features.where(F.col("business_date").between(F.lit(history_from), F.lit(last))))
        alerts = R.alerts(history, read(names["account_counterparty"]).where(F.split("account_key", r"\|")[1].isin(*setup.variants)), rules, first, last).select("rule_id", "account_key", "business_date", "txn_ids").persist()
        raised = {(r["rule_id"], r["account_key"], r["business_date"]) for r in alerts.select("rule_id", "account_key", "business_date").distinct().collect()}
        pointed = alerts.select("rule_id", F.split("account_key", r"\|")[1].alias("variant"), F.explode("txn_ids").alias("txn_id")).join(F.broadcast(labels), "txn_id").where("pattern_id IS NOT NULL")
        hit = {(r["rule_id"], r["variant"], r["pattern_id"]) for r in pointed.select("rule_id", "variant", "pattern_id").distinct().collect()}
        alerts.unpersist()

        log.section("4/5 score the transfers")
        kept = {name: {} for name in models}
        scores = {name: [] for name in models}
        most = {v: max((split[v] for split in setup.splits), default=0) for v in setup.variants}
        best_of = {v: {} for v in setup.variants}
        of_held = []
        truth, learnt, strangers, where, when = [], [], [], [], []
        cases = {"held": {v: set() for v in setup.variants}, "learnt": {v: set() for v in setup.variants}}
        for n in range(days):
            day = first + timedelta(days=n)
            of_day = F.col("business_date") == F.lit(day)
            one = (M.with_pair_history(labelled.where(of_day), pairs.where(of_day)).select("txn_id", "variant", "from_account_key", "to_account_key", *M.FEATURES, "is_sar", "pattern_id", "is_held").toPandas())
            in_a_case = one["is_sar"] & one["pattern_id"].notna()
            # after the days it learnt from new cases begin, which it has never seen either; in a trial the days are too close for many, and only the held ones are judged
            kept_from_it = (in_a_case & ~one["pattern_id"].isin(learnt_from)) if is_last_look else one["is_held"]
            was_learnt = (in_a_case & ~kept_from_it).to_numpy(dtype=bool)
            truth.append(one["is_sar"].to_numpy(dtype=bool))
            learnt.append(was_learnt)
            strangers.append((~one["from_account_key"].isin(launderers) & ~one["to_account_key"].isin(launderers)).to_numpy(dtype=bool))
            where.append(one["variant"].map({v: i for i, v in enumerate(setup.variants)}).to_numpy(dtype=np.int8))
            when.append(np.full(len(one), n, dtype=np.int16))
            for kind, rows_of in (("held", kept_from_it), ("learnt", was_learnt)):
                for variant, case in one.loc[rows_of, ["variant", "pattern_id"]].drop_duplicates().itertuples(index=False):
                    cases[kind][variant].add(case)
            ids = one["txn_id"].to_numpy(dtype=str)
            for name, check in models.items():
                score = fitted[name].predict(M.matrix(one, check.features)).astype(np.float32)
                scores[name].append(score)
                order = M.best_first(score, ids)
                kept[name][day] = _scored(one, order[:max(*setup.transfers_per_day, final.transfers_per_day)], was_learnt)
                if name == "model":
                    rank = np.empty(len(order), dtype=np.int64)
                    rank[order] = np.arange(1, len(order) + 1)
                    is_held = one["is_held"].to_numpy(dtype=bool)
                    of_held.append(one.loc[is_held, ["variant", "pattern_id", "from_account_key", "to_account_key", "amount", "pair_known_days", *M.PAIR]].assign(rank=rank[is_held]))
                    for v in setup.variants:
                        best_of[v][day] = _scored(one, order[(one["variant"] == v).to_numpy()[order]][:most[v]], was_learnt)
        held = cases["held"]
        if not all(held.values()):
            return _stop(log, "a data set has no held case in the days that are judged: its recall would be a guess")
        if is_last_look:
            return _last_look(log, final, setup, kept["model"], raised, hit, held, days, said)
        everything, unseen, stranger, variant_of, day_of = (np.concatenate(part) for part in (truth, learnt, strangers, where, when))
        unseen, score = ~unseen, np.concatenate(scores["model"])
        log.info("scored", transfers=len(everything), laundering=int(everything.sum()), share=f"{everything.mean():.5f}", average_precision=f"{M.average_precision(everything, score):.3f}",
                 average_precision_unseen=f"{M.average_precision(everything[unseen], score[unseen]):.3f}",
                 **_counted({v: len(held[v]) for v in setup.variants}, "held_cases_"))

        log.section("5/5 the price of recall")
        in_use = sorted({rule.rule_id for rule in rules})
        for beside in dict.fromkeys([(), *[(rule_id,) for rule_id in in_use], tuple(in_use)]):          # no rule, each of them, and all
            accounts = {(account, day) for rule_id, account, day in raised if rule_id in beside}
            rule_cases = {v: {case for rule_id, variant, case in hit if rule_id in beside and variant == v} for v in setup.variants}
            name = " + ".join(beside) or "no rule"
            if beside:
                log.info("rules alone", rules=name, alerts_per_day=f"{len(accounts) / days:.0f}", **_named({v: len(rule_cases[v] & held[v]) / len(held[v]) for v in setup.variants}))
            said[name] = M.steps(kept["model"], accounts, rule_cases, held, setup)
            for step in said[name]:
                log.info("with the model", rules=name, transfers_per_day=step.transfers_per_day, alerts_per_day=f"{len(accounts) / days + step.new_alerts_per_day:.0f}", right_transfers=f"{step.right:.3f}",
                         right_unseen=f"{step.right_unseen:.3f}", **_named(step.recall))

        if setup.splits:
            _each_its_own(log, final, setup, best_of, raised, hit, held, days, said)
        _which_it_misses(log, final, setup, kept["model"], hit, pd.concat(of_held), labelled, labels, said)
        log.section("does it learn the pattern or the answers")
        said["learnt days"], said["new days"] = ap_learnt, M.average_precision(everything[unseen], score[unseen])
        log.info("average precision", days_it_learnt_from=f"{ap_learnt:.3f}", new_days_without_learnt_cases=f"{said['new days']:.3f}", chance=f"{everything[unseen].mean():.4f}")
        for per_day in setup.transfers_per_day:
            log.info("cases found", transfers_per_day=per_day, **_named(M.found_cases(kept["model"], per_day, held), "kept_from_it_"), **_named(M.found_cases(kept["model"], per_day, cases["learnt"]), "known_to_it_"))
        for name, part in (("accounts it never saw launder", unseen & stranger), ("accounts it saw launder", unseen & ~stranger)):
            log.info(name, transfers=int(part.sum()), laundering=int(everything[part].sum()), average_precision=f"{M.average_precision(everything[part], score[part]):.3f}", chance=f"{everything[part].mean():.4f}")
        log.info("day after day", **{f"{first + timedelta(days=n):%m_%d}": f"{M.average_precision(everything[part], score[part]):.3f}" for n in range(days) for part in [unseen & (day_of == n)]})
        compared = max([n for n in setup.transfers_per_day if n <= 1500], default=max(setup.transfers_per_day))
        for name in models:
            one = np.concatenate(scores[name])
            shares = {v: M.average_precision(everything[part], one[part]) for i, v in enumerate(setup.variants) for part in [unseen & (variant_of == i)]}
            said[name] = (shares, M.found_cases(kept[name], compared, held))
            log.info("check", name=name, **_named(shares, "average_precision_"), transfers_per_day=compared, **_named(said[name][1], "cases_"))
        log.section("result: finished")
        log.info("the trial finished", seconds=f"{time.monotonic() - started:.0f}")
        return 0
    finally:
        labels.unpersist()
        pairs.unpersist()


def _each_its_own(log: Log, final: M.Final, setup: M.Setup, best_of: dict, raised: set, hit: set, held: dict[str, set], days: int, said: dict) -> None:
    """The same number of transfers, divided between the data sets before anybody looks: the one where laundering is rare does not lose its place to the other."""
    log.section("each data set its own number")
    accounts = {(account, day) for rule_id, account, day in raised if rule_id in final.beside}
    rule_cases = {v: {case for rule_id, variant, case in hit if rule_id in final.beside and variant == v} for v in setup.variants}
    found = []
    for split in setup.splits:
        looked_at, total = M.divided(best_of, split), sum(split.values())
        [step] = M.steps(looked_at, accounts, rule_cases, held, dataclasses.replace(setup, transfers_per_day=(total,)))
        found.append((split, step))
        log.info("a split", **_counted(split, "transfers_"), rules=" + ".join(final.beside), alerts_per_day=f"{len(accounts) / days + step.new_alerts_per_day:.0f}", right_transfers=f"{step.right:.3f}",
                 right_unseen=f"{step.right_unseen:.3f}", **_named({v: right for v, (_, right) in M.right_by_variant(looked_at, total).items()}, "right_"), mean=f"{sum(step.recall.values()) / len(step.recall):.3f}",
                 **_named(step.recall, "cases_"))
    said["splits"], said["best split"] = found, M.best_split(found, final.least_right)
    if best := said["best split"]:
        log.info("the best split", **_counted(best[0], "transfers_"), least_right=final.least_right, **_named(best[1].recall, "cases_"))
    else:
        log.info("no split has enough right transfers", least_right=final.least_right)


def _which_it_misses(log: Log, final: M.Final, setup: M.Setup, best: dict, hit: set, transfers: pd.DataFrame, labelled: DataFrame, labels: DataFrame, said: dict) -> None:
    """The cases that it was kept from, sorted. Found is what `final` says: so many of the best transfers of each day, and the rules beside them."""
    log.section("which cases it misses")
    first, last = setup.validation.first, setup.validation.last
    began = {r["pattern_id"]: r["first"] for r in labelled.where(F.col("is_held") & (F.col("business_date") <= F.lit(last))).groupBy("pattern_id").agg(F.min("business_date").alias("first")).collect()}
    kinds = {r["pattern_id"]: r["typology"] for r in labels.where("pattern_id IS NOT NULL").select("pattern_id", "typology").distinct().collect()}
    found = {v: {t.case for day in best.values() for t in day[:final.transfers_per_day] if t.is_sar and t.case and t.variant == v}
             | {case for rule_id, variant, case in hit if rule_id in final.beside and variant == v} for v in setup.variants}
    said["missed"] = X.sort_cases(transfers, kinds, began, first, found)
    for one in said["missed"]:
        log.info("cases", variant=one.variant, by=one.way, value=one.value, cases=one.cases, missed=one.cases - one.found, found=f"{one.found / one.cases:.3f}")


def _last_look(log: Log, final: M.Final, setup: M.Setup, best: dict, raised: set, hit: set, held: dict[str, set], days: int, said: dict) -> int:
    """The answer of the holdout: what was fixed before, beside the rules in use today, and whether it passes. The answer is logged first: a job that dies after
    it has said a part of the holdout would leave a look without an answer."""
    n_cases = sum(len(cases) for cases in held.values())

    def together(shares: dict[str, float]) -> float:
        return sum(round(shares[v] * len(cases)) for v, cases in held.items()) / n_cases             # whole cases: a share that is exactly enough stays enough

    def of(beside: tuple[str, ...]) -> tuple[set, dict[str, set]]:
        return {(account, day) for rule_id, account, day in raised if rule_id in beside}, {v: {case for rule_id, variant, case in hit if rule_id in beside and variant == v} for v in setup.variants}

    in_use = tuple(sorted({rule_id for rule_id, *_ in raised}))
    accounts, cases = of(in_use)
    rules_alone = {v: len(cases[v] & held[v]) / len(held[v]) for v in setup.variants}
    found = {beside: (len(of(beside)[0]), M.steps(best, *of(beside), held, setup)[0]) for beside in dict.fromkeys([(), final.beside])}
    step = found[final.beside][1]
    share = together(step.recall)
    said["passes"], said["last look"] = share >= final.least_cases and step.right >= final.least_right, (share, step)

    log.section("5/5 the last look")
    log.info("the answer", passes=said["passes"], cases=f"{share:.3f}", least_cases=final.least_cases, right=f"{step.right:.3f}", least_right=final.least_right)
    log.info("judged by the cases it learnt nothing from", **_counted({v: len(cases) for v, cases in held.items()}, "cases_"))
    log.info("rules alone", rules=" + ".join(in_use), alerts_per_day=f"{len(accounts) / days:.0f}", both=f"{together(rules_alone):.3f}", **_named(rules_alone))
    for beside, (n_alerts, one) in found.items():
        log.info("with the model", rules=" + ".join(beside) or "no rule", transfers_per_day=one.transfers_per_day, alerts_per_day=f"{n_alerts / days + one.new_alerts_per_day:.0f}",
                 right_transfers=f"{one.right:.3f}", right_unseen=f"{one.right_unseen:.3f}", both=f"{together(one.recall):.3f}", **_named(one.recall))
    for v, (looked_at, right) in M.right_by_variant(best, final.transfers_per_day).items():
        log.info("transfers looked at", variant=v, per_day=f"{looked_at / days:.0f}", right=f"{right:.3f}")
    log.section("result: finished")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("mode", choices=["try", "confirm", "release"])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--mlflow", help="release: the address of MLflow")
    args = parser.parse_args(argv)
    if (args.mode == "release") != bool(args.mlflow):
        parser.error("release needs --mlflow, and no other mode takes it")
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        if args.mode == "release":
            return transfer_release.run(spark, args.run_id, spark.table, log, mlflow_runs.Mlflow(args.mlflow))
        return run(spark, args.mode, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the trial of the transfer model failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
