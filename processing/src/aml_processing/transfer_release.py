"""UC6, step 3 of the model of IBM: train what `final` of reference/transfer_model.yaml fixed, once more, and put it into MLflow with its report, for the approval of
document 07.

    train_transfer_model.py release --run-id <id> --mlflow <address>

It is the model of the look at the holdout: the same days, settings and features, and the same cases kept back. It reads no label after `learn_until` and judges nothing
again. The same rows give the same file, byte for byte, which is how a validator can check it: train it again and compare the hash.

Its run of MLflow has `model/model.txt` (LightGBM's own text), `model/manifest.json` (what it learnt from, what it must be given, and the hashes) and `report.md`. Nothing here
registers a version or asks for an approval: the DAG model_train_submit does, after this job ended well.
"""
import hashlib
import json
import platform
import time

import numpy as np
from pyspark.sql import functions as F

from aml_processing import mlflow_runs, transfer_model as M

EXPERIMENT = "svc-mlops/transfer_model"          # the prefix keeps the hands of people off its files (deploy/helm/mlflow/values.yaml)
BETTER_THAN_CHANCE = 10


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def rows_sha256(rows, features: list[str]) -> str:
    """Of what was learnt from, in an order that does not depend on how Spark brought it."""
    rows = rows.sort_values("txn_id")
    parts = (M.matrix(rows, features).tobytes(), rows["is_sar"].to_numpy(dtype=np.int8).tobytes(), rows["weight"].to_numpy(dtype=np.int32).tobytes(), "\n".join(rows["txn_id"]).encode())
    return sha256(b"".join(hashlib.sha256(part).digest() for part in parts))


def made_with(spark) -> dict[str, str]:
    import lightgbm
    import pandas

    return {"python": platform.python_version(), "lightgbm": lightgbm.__version__, "numpy": np.__version__, "pandas": pandas.__version__,
            "image": spark.conf.get("spark.kubernetes.container.image", "not in the cluster")}


def faults(features: list[str], rows: int, laundering: int, precision: float, chance: float) -> list[str]:
    """Why this must not be submitted (the automatic gate of document 07). Whether it is good enough is for the validator to say."""
    found = []
    if unknown := set(features) - set(M.FEATURES):
        found.append(f"features that the model may not have: {sorted(unknown)}")
    if leaks := [f for f in features if any(word in f for word in ("account", "txn", "label", "sar", "pattern", "typology", "held"))]:
        found.append(f"features that name an account or the answer: {leaks}")
    if not laundering or laundering == rows:
        found.append(f"{laundering} of the {rows} rows are laundering: there is nothing to tell apart")
    if not precision >= min(BETTER_THAN_CHANCE * chance, (1 + chance) / 2):          # where laundering is not rare, half of the way from chance to perfect
        found.append(f"an average precision of {precision:.4f} on the days it learnt from, where chance is {chance:.4f}: it learnt nothing")
    return found


def report(setup: M.Setup, manifest: dict) -> str:
    final, look = setup.final, setup.final.look
    share = lambda x: f"{100 * x:.1f}%"
    passed = "passed" if look["passes"] else "**did not pass**"
    return f"""# The transfer model of IBM, for validation

It scores every ACH transfer of IBM at the end of its day. The {final.transfers_per_day:,} highest of a day are pointed at, one alert for each sender.

## The result to judge

On {setup.holdout.first} to {setup.holdout.last}, looked at once, on {final.looked_at}, it {passed} what was agreed before.

| | Needed | Found |
|---|---|---|
| Laundering cases found, with {", ".join(final.beside)} | {share(final.least_cases)} | {share(look["cases"])} |
| Transfers pointed at that are laundering | {share(final.least_right)} | {share(look["right"])} |

- Judged by the cases that it had learnt nothing from: {share(look["cases_hi_large"])} of {look["judged_hi_large"]:,} in HI-Large, and {share(look["cases_li_large"])} of {look["judged_li_large"]:,} in LI-Large.
- {look["alerts_per_day"]:,} alerts a day. The rules {look["rules"]} found {share(look["cases_of_the_rules"])} of the same cases, with {look["alerts_of_the_rules"]:,}. R4 looks at other payments too and was not compared.

{final.why_still}

## What to know before deciding

- The holdout is used up. No later number comes from days that nobody has looked at.
- The look kept no file of its model. That this is the same one follows from the code, and from the same number of rows: {look["learnt_rows"]:,}, {look["learnt_laundering"]:,} of them laundering.
- The jobs that trained and looked ran as `svc-mlops`. Document 07 wants the labels of the last eight weeks read by the validator alone.
- The data are made by a generator. A pattern that is clear here can be weak in a real bank.

## How to check it

An administrator of Airflow runs the DAG `model_train_submit` again with `submit` off. The last line of its log names the version that is the same file. When the hash is another
one, compare that of the rows, and then the versions below: other rows mean other data, and a new library can write the same trees in other digits.

| | |
|---|---|
| Learnt from | {manifest["learnt_from"]["first_day"]} to {manifest["learnt_from"]["last_day"]}, {manifest["learnt_from"]["rows"]:,} transfers, {manifest["learnt_from"]["laundering"]:,} of them laundering |
| Left out on purpose | one laundering case in {manifest["learnt_from"]["held_one_in"]}, and all ordinary transfers but one in {manifest["learnt_from"]["ordinary_one_in"]}, which counts {manifest["learnt_from"]["ordinary_one_in"]} times |
| Hash of these rows | `{manifest["learnt_from"]["sha256"]}` |
| Hash of `model/model.txt` | `{manifest["model_sha256"]}` |
| Features | {len(manifest["features"])}, in `model/manifest.json` |
| Made with | {", ".join(f"{k} {v}" for k, v in manifest["made_with"].items())} |
"""


def run(spark, run_id: str, read, log, mlflow: mlflow_runs.Mlflow, setup: M.Setup | None = None) -> int:
    from aml_processing.transfer_model_job import _stop, tables

    started, names, setup = time.monotonic(), tables(), setup or M.load_setup()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    final, setup = setup.final, M.for_the_holdout(setup)
    if not final.look or not final.looked_at:
        return _stop(log, "the file says nothing about the look at the holdout: a validator would have nothing to judge")
    if set(M.PAIR) - set(final.drop):
        return _stop(log, f"{', '.join(M.PAIR)} are made in the trial only: a model that needs them cannot be used yet")
    days = F.col("business_date").between(F.lit(setup.train.first), F.lit(final.learn_until))
    log.section("1/3 train")
    log.info("the fixed model", run_id=run_id, learns=f"{setup.train.first}..{final.learn_until}")
    features = read(names["ach_transfer_daily"]).where(days & F.col("variant").isin(*setup.variants))
    if gone := M.missing_days(features, setup.variants, setup.train.first, final.learn_until):
        return _stop(log, f"{len(gone)} days of a data set have no transfer, the first is {gone[0][1]} of {gone[0][0]}")
    labels = read(names["txn_label"]).where(days & F.col("is_sar")).select("txn_id", "is_sar", "pattern_id")
    rows = M.training_rows(M.with_labels(features, labels, setup.held_one_in), setup).toPandas()
    check = M.Check(drop=final.drop)
    bad = int(rows["is_sar"].sum())
    if not bad or bad == len(rows):
        return _stop(log, f"{bad} of the {len(rows)} transfers to learn from are laundering: there is nothing to tell apart")
    if (len(rows), bad) != (final.look["learnt_rows"], final.look["learnt_laundering"]):
        return _stop(log, f"{len(rows)} transfers to learn from, {bad} of them laundering, and the look had {final.look['learnt_rows']} and {final.look['learnt_laundering']}: this would be another model")
    model = M.fit(rows, setup, check)
    weight = rows["weight"].to_numpy()
    is_sar = rows["is_sar"].to_numpy(dtype=bool)
    precision, chance = M.average_precision(is_sar, model.predict(M.matrix(rows, check.features)), weight), float((is_sar * weight).sum() / weight.sum())
    if found := faults(model.feature_name(), len(rows), bad, precision, chance):
        return _stop(log, "not fit to be submitted: " + "; ".join(found))

    text = model.model_to_string().encode()
    manifest = {"model": "transfer_model", "model_sha256": sha256(text), "features": model.feature_name(), "variants": list(setup.variants),
                "transfers_per_day": final.transfers_per_day, "beside": list(final.beside), "airflow_run_id": run_id,
                "learnt_from": {"first_day": str(setup.train.first), "last_day": str(final.learn_until), "rows": len(rows), "laundering": bad, "held_one_in": setup.held_one_in,
                                "ordinary_one_in": setup.ordinary_one_in, "sha256": rows_sha256(rows, check.features)},
                "made_with": made_with(spark)}
    log.info("trained", transfers=len(rows), laundering=bad, features=len(manifest["features"]), average_precision=f"{precision:.3f}", chance=f"{chance:.4f}", seconds=f"{time.monotonic() - started:.0f}")

    log.section("2/3 put it into MLflow")
    experiment = mlflow.experiment(EXPERIMENT)
    mlflow_run, folder = mlflow.start(experiment, run_id, {"airflow_run_id": run_id, "model_sha256": manifest["model_sha256"]})
    went_well = False
    try:
        mlflow.say(mlflow_run, {**setup.settings, "rounds": setup.rounds, "learnt_until": final.learn_until, "features": len(manifest["features"]), "rows_sha256": manifest["learnt_from"]["sha256"]},
                   {"average_precision_learnt_days": precision, **{f"holdout_{k}": float(v) for k, v in final.look.items() if type(v) in (int, float)}})
        mlflow.store(folder, "model/model.txt", text)
        mlflow.store(folder, "model/manifest.json", json.dumps(manifest, indent=1).encode())
        mlflow.store(folder, "report.md", report(setup, manifest).encode())
        went_well = True
    finally:
        mlflow.end(mlflow_run, went_well)
    log.section("3/3 result: finished")
    log.info("the model is in MLflow", mlflow_run=mlflow_run, model_sha256=manifest["model_sha256"], rows_sha256=manifest["learnt_from"]["sha256"])
    return 0
