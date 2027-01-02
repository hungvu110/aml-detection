"""The scoring of a day with the champion: which alerts it makes, and when it makes none."""
import dataclasses
import datetime as dt
import hashlib
import json

import lightgbm
import pytest
from pyspark.sql import functions as F

from aml_processing import mlflow_runs, transfer_model as M, transfer_scoring as X

from test_transfer_model import H, L, SETUP, Heard, made  # noqa: F401 (`made` is a fixture)

DAY = dt.date(2022, 9, 1)                # the model below learnt from 29 to 31 August
DROP = ("hour_of_day", "day_of_week", *M.PAIR)
ALERTS = X.tables()["alert_raw"]


@pytest.fixture(scope="module")
def champion(spark, made):  # noqa: F811
    setup = dataclasses.replace(SETUP, ordinary_one_in=1)
    model = M.fit(M.training_rows(M.with_labels(made[0], made[1], 2), setup).toPandas(), setup, M.Check(drop=DROP))
    text = model.model_to_string().encode()
    return mlflow_runs.Champion("7", text, {"model_sha256": hashlib.sha256(text).hexdigest(), "transfers_per_day": 50, "variants": [H, L], "learnt_from": {"last_day": "2022-08-31"}})


class Mlflow:
    def __init__(self, champion):
        self.found = champion

    def champion(self, name):
        assert name == "transfer_model"
        if isinstance(self.found, Exception):
            raise self.found
        return self.found


def score(spark, made, champion, day=DAY, **change):  # noqa: F811
    features = made[0]
    senders = features.select(F.col("from_account_key").alias("account_key")).distinct()
    rules = spark.createDataFrame([(DAY, f"ibm|{H}|1|bad1", "RULE", False), (DAY, f"ibm|{H}|1|bad2", "RULE", True), (DAY, f"ibm|{L}|1|nobody", "RULE", False)],
                                  "business_date date, account_key string, detector string, is_shadow boolean")
    given = {**dict(zip(X.tables().values(), (features, senders, rules))), **change}
    asked, written, log = [], {}, Heard()
    code = X.run(spark, str(day), "run-1", Mlflow(champion), read=lambda name: asked.append(name) or given[name], write=lambda df, table, _: written.__setitem__(table, df.collect()), log=log)
    return code, written.get(ALERTS), asked, log.text


def test_a_day_without_the_rules_is_scored_and_the_log_says_that_they_did_not_run(spark, made, champion):  # noqa: F811
    code, found, _, text = score(spark, made, champion, dt.date(2022, 9, 2))             # the rules have alerts on DAY only
    assert code == 0 and found and "they did not run yet" in text and "in_both" not in text


def test_the_best_transfers_of_the_day_become_one_alert_for_each_sender_and_nobody_works_on_them(spark, made, champion):  # noqa: F811
    code, found, asked, text = score(spark, made, champion)
    assert code == 0 and set(asked) == set(X.tables().values())                       # no label among them
    assert all(a["is_shadow"] is True and (a["detector"], a["rule_id"], a["rule_version"], a["variant"]) == ("ML", "transfer_model", "7", None) for a in found)
    assert {(a["business_date"], a["source_system"], a["run_id"]) for a in found} == {(DAY, "IBM", "run-1")} and len({a["alert_id"] for a in found}) == len(found)
    pointed = [i for a in found for i in a["txn_ids"]]
    assert len(pointed) == len(set(pointed)) == 50 and {a["threshold"]["transfers_per_day"] for a in found} == {50.0}
    assert {f"ibm|{v}|1|bad{n}" for v in (H, L) for n in range(20)} <= {a["account_key"] for a in found}                 # the 40 that launder come first
    assert sorted(a["observed_value"]["rank"] for a in found)[0] == 1.0 and {"score", "rank", "transfers", "amount"} == set(found[0]["observed_value"])
    assert "accounts_of_the_rules=2" in text and "in_both=1" in text and "ibm|" not in text                              # no account in the log


def test_many_transfers_of_one_sender_are_one_alert_with_the_best_first(spark, made, champion):  # noqa: F811
    one = f"ibm|{H}|1|bad3"
    features = made[0].withColumn("from_account_key", F.when(F.col("txn_id").startswith(f"{H}b"), one).otherwise(F.col("from_account_key")))
    _, found, _, _ = score(spark, made, champion, **{X.tables()["ach_transfer_daily"]: features})
    [alert] = [a for a in found if a["account_key"] == one]
    assert alert["observed_value"]["transfers"] == len(alert["txn_ids"]) == 20 and alert["observed_value"]["amount"] == sum(9000 + n for n in range(20))
    model = X.best_transfers(features.where(F.col("business_date") == F.lit(DAY)).toPandas(), lightgbm.Booster(model_str=champion.text.decode()), 50)
    rank = {i: r for i, _, r in model}
    assert [rank[i] for i in alert["txn_ids"]] == sorted(rank[i] for i in alert["txn_ids"]) and alert["observed_value"]["rank"] == min(rank[i] for i in alert["txn_ids"])


def test_the_same_day_gives_the_same_alerts_and_another_day_others(spark, made, champion):  # noqa: F811
    def ids(day):
        return {(a["alert_id"], tuple(a["txn_ids"])) for a in score(spark, made, champion, day)[1]}
    assert ids(DAY) == ids(DAY) and not {i for i, _ in ids(DAY)} & {i for i, _ in ids(dt.date(2022, 9, 2))}


def test_it_scores_no_day_that_the_model_learnt_from(spark, made, champion):  # noqa: F811
    code, found, _, text = score(spark, made, champion, dt.date(2022, 8, 31))
    assert (code, found) == (1, None) and "learnt from the days until 2022-08-31" in text


def test_a_data_set_without_a_transfer_stops_the_day(spark, made, champion):  # noqa: F811
    code, found, _, text = score(spark, made, champion, **{X.tables()["ach_transfer_daily"]: made[0].where(f"variant = '{H}'")})
    assert (code, found) == (1, None) and "LI-Large: no transfer on 2022-09-01" in text
    assert score(spark, made, champion, dt.date(2022, 12, 1))[:2] == (1, None)


def test_a_model_with_a_feature_that_the_table_does_not_have_is_not_used(spark, made, champion):  # noqa: F811
    setup = dataclasses.replace(SETUP, ordinary_one_in=1)
    pairs = M.pair_history(made[0], SETUP.train.first, SETUP.holdout.last)
    other = M.fit(M.training_rows(M.with_labels(made[0], made[1], 2), setup, pairs).toPandas(), setup).model_to_string().encode()
    code, found, _, text = score(spark, made, champion._replace(text=other))
    assert (code, found) == (1, None) and "pair_back_n_before, pair_out_n_before" in text


def test_an_account_that_silver_does_not_know_closes_the_gate(spark, made, champion):  # noqa: F811
    code, found, _, _ = score(spark, made, champion, **{X.tables()["account"]: spark.createDataFrame([("x",)], "account_key string")})
    assert (code, found) == (1, None)


def test_without_a_champion_nothing_is_read_or_written(spark, made):  # noqa: F811
    with pytest.raises(mlflow_runs.MlflowError):
        score(spark, made, mlflow_runs.MlflowError("no champion"))


TEXT = b"tree\n"
SHA = hashlib.sha256(TEXT).hexdigest()


def asked_of(monkeypatch, text=TEXT, source="mlflow-artifacts:/1/r/artifacts/model", tags=None, manifest_sha=SHA):
    mlflow, paths = mlflow_runs.Mlflow("http://m", token=lambda: "t"), []
    version = {"version": "4", "source": source, "tags": [{"key": k, "value": v} for k, v in ({"model_gov_version": "2", "model_sha256": SHA} if tags is None else tags).items()]}

    def ask(method, path, body=None):
        paths.append((method, path))
        if "registered-models/alias" in path:
            return json.dumps({"model_version": version}).encode()
        return text if path.endswith("model.txt") else json.dumps({"model_sha256": manifest_sha}).encode()
    monkeypatch.setattr(mlflow, "ask", ask)
    return mlflow, paths


def test_the_champion_is_the_file_that_was_registered(monkeypatch):
    mlflow, paths = asked_of(monkeypatch)
    assert mlflow.champion("transfer_model") == ("2", TEXT, {"model_sha256": SHA})
    assert paths == [("GET", "/api/2.0/mlflow/registered-models/alias?name=transfer_model&alias=champion"),
                     *(("GET", f"/api/2.0/mlflow-artifacts/artifacts/1/r/artifacts/model/{name}") for name in ("model.txt", "manifest.json"))]


@pytest.mark.parametrize("change, words", [
    ({"text": b"another tree\n"}, "not the file that was approved"),
    ({"text": b"another tree\n", "manifest_sha": hashlib.sha256(b"another tree\n").hexdigest()}, "not the file that was approved"),        # the manifest was changed with it
    ({"tags": {"model_sha256": SHA}}, "did not come by the way of document 07"),
    ({"source": "s3://somewhere/model"}, "did not come by the way of document 07"),
])
def test_another_file_or_another_way_is_refused(monkeypatch, change, words):
    mlflow, _ = asked_of(monkeypatch, **change)
    with pytest.raises(mlflow_runs.MlflowError, match=words):
        mlflow.champion("transfer_model")
