"""The training of the fixed model, and what it puts into MLflow."""
import dataclasses
import datetime as dt
import hashlib
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from pyspark.sql import functions as F

from aml_processing import mlflow_runs, transfer_model as M, transfer_model_job as J, transfer_release as X

from test_transfer_model import H, SETUP, Heard, held, made  # noqa: F401 (`made` is a fixture)

LOOK = {"passes": False, "cases": 0.782, "cases_hi_large": 0.984, "cases_li_large": 0.736, "judged": 1354, "right": 0.922, "alerts_per_day": 1362, "cases_of_the_rules": 0.497, "alerts_of_the_rules": 977}
FIXED = dataclasses.replace(SETUP, final=dataclasses.replace(SETUP.final, drop=("hour_of_day", "day_of_week", *M.PAIR), looked_at=dt.date(2027, 1, 2), look=LOOK, why_still="The owner chose it."))


class Kept:
    """MLflow, as far as the job asks it."""
    def __init__(self, broken=None):
        self.files, self.runs, self.said, self.broken = {}, {}, [], broken

    def experiment(self, name):
        return f"id of {name}"

    def start(self, experiment, name, tags):
        self.runs["r1"] = {"experiment": experiment, "tags": tags}
        return "r1", "7/r1/artifacts"

    def say(self, run, params, metrics):
        self.said.append((params, metrics))

    def store(self, folder, name, content):
        if name == self.broken:
            raise mlflow_runs.MlflowError("the disk is full")
        self.files[f"{folder}/{name}"] = content

    def end(self, run, went_well):
        self.runs[run]["went_well"] = went_well


def release(spark, made, setup=FIXED, mlflow=None, **change):
    features, labels, _ = made
    asked, names, mlflow, log = [], J.tables(), mlflow or Kept(), Heard()
    given = {names["ach_transfer_daily"]: features, names["txn_label"]: labels, **change}
    code = X.run(spark, "run-1", lambda name: asked.append(name) or given[name], log, mlflow, setup)
    return code, mlflow, asked, log.text


def test_the_fixed_model_goes_into_mlflow_with_what_a_validator_needs(spark, made):
    code, mlflow, asked, text = release(spark, made)
    assert code == 0 and mlflow.runs["r1"]["went_well"] is True and mlflow.runs["r1"]["experiment"] == "id of svc-mlops/transfer_model"
    model, manifest, report = (mlflow.files[f"7/r1/artifacts/{name}"] for name in ("model/model.txt", "model/manifest.json", "report.md"))
    manifest = json.loads(manifest)
    assert manifest["model_sha256"] == hashlib.sha256(model).hexdigest() == mlflow.runs["r1"]["tags"]["model_sha256"] and mlflow.runs["r1"]["tags"]["airflow_run_id"] == "run-1"
    assert manifest["features"] == [f for f in M.STORED if f not in ("hour_of_day", "day_of_week")] and manifest["transfers_per_day"] == 40
    # learnt until 2 September, and the cases that were kept back are not in it
    n_known = 40 - len(held(spark, [f"{v}|{n}" for v in SETUP.variants for n in range(20)]))
    assert (manifest["learnt_from"]["first_day"], manifest["learnt_from"]["last_day"], manifest["learnt_from"]["laundering"]) == ("2022-08-29", "2022-09-02", 5 * n_known)
    report = report.decode()
    assert "**did not pass**" in report and "| 85.0% | 78.2% |" in report and manifest["model_sha256"] in report and "The owner chose it." in report
    for said in (text, report, json.dumps(manifest)):
        assert "ibm|" not in said and f"{H}|" not in said
    assert set(asked) == {J.tables()["ach_transfer_daily"], J.tables()["txn_label"]}


def test_the_same_rows_give_the_same_file_and_later_days_change_nothing(spark, made):
    features, labels, _ = made
    first = release(spark, made)[1].files["7/r1/artifacts/model/model.txt"]
    wrong = labels.unionByName(features.where("business_date >= DATE'2022-09-03' AND txn_id LIKE '%o%'").select("txn_id", "business_date", F.lit(True).alias("is_sar"), F.lit(f"{H}|1").alias("pattern_id"), F.lit("X").alias("typology")))
    names = J.tables()
    again = release(spark, made, **{names["ach_transfer_daily"]: features.repartition(7), names["txn_label"]: wrong})[1].files["7/r1/artifacts/model/model.txt"]
    assert again == first
    fewer = labels.where("NOT (business_date = DATE'2022-08-30' AND pattern_id = 'HI-Large|1')")          # one laundering transfer that is not known as one
    known, less = (json.loads(release(spark, made, **change)[1].files["7/r1/artifacts/model/manifest.json"])["learnt_from"]["sha256"] for change in ({}, {names["txn_label"]: fewer}))
    assert known != less


def test_what_cannot_be_judged_or_used_is_not_made(spark, made):
    features, labels, _ = made
    names, final = J.tables(), FIXED.final
    for setup in (dataclasses.replace(FIXED, final=dataclasses.replace(final, look={})), dataclasses.replace(FIXED, final=dataclasses.replace(final, drop=("hour_of_day",)))):
        code, mlflow, asked, _ = release(spark, made, setup)
        assert code == 1 and not mlflow.runs and not asked
    for change in ({names["txn_label"]: labels.where("false")}, {names["ach_transfer_daily"]: features.where("business_date <> DATE'2022-09-01'")}):
        code, mlflow, *_ = release(spark, made, **change)
        assert code == 1 and not mlflow.runs


def test_a_run_whose_files_are_not_all_there_has_failed(spark, made):
    mlflow = Kept(broken="report.md")
    with pytest.raises(mlflow_runs.MlflowError):
        release(spark, made, mlflow=mlflow)
    assert mlflow.runs["r1"]["went_well"] is False


@pytest.mark.parametrize("change, words", [({"features": ["amount", "from_account_key"]}, "name an account"), ({"features": ["amount", "is_sar"]}, "may not have"), ({"laundering": 0}, "nothing to tell apart"),
                                           ({"precision": 0.05}, "learnt nothing"), ({"precision": float("nan")}, "learnt nothing")])
def test_the_automatic_gate(change, words):
    fit = {"features": ["amount"], "rows": 100, "laundering": 10, "precision": 0.6, "chance": 0.01}
    assert X.faults(**fit) == X.faults(**{**fit, "chance": 0.3, "precision": 0.9}) == [] and X.faults(**{**fit, "chance": 0.3}) and words in " ".join(X.faults(**{**fit, **change}))


def test_the_file_of_the_repository_can_be_released():
    setup = M.load_setup()
    assert set(M.PAIR) <= set(setup.final.drop) and setup.final.look["passes"] is False and setup.final.why_still
    assert "78.2%" in X.report(M.for_the_holdout(setup), {"learnt_from": {"first_day": "a", "last_day": "b", "rows": 1, "laundering": 1, "sha256": "x"}, "model_sha256": "y", "features": []})


def test_the_calls_to_mlflow():
    """Against a server that only listens: the address, the token and the body."""
    heard = []

    class Listens(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def answer(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            heard.append((self.command, self.path, self.headers["Authorization"], body))
            there = {"runs/create": {"run": {"info": {"run_id": "r", "artifact_uri": "mlflow-artifacts:/7/r/artifacts"}}}, "experiments/create": {"experiment_id": "7"}}
            known = next((v for k, v in there.items() if self.path.endswith(k)), None)
            self.send_response(404 if "get-by-name" in self.path else 403 if "refused" in self.path else 200)
            self.end_headers()
            self.wfile.write(json.dumps(known or {}).encode())
        do_GET = do_POST = do_PUT = answer

    server = HTTPServer(("127.0.0.1", 0), Listens)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        mlflow = mlflow_runs.Mlflow(f"http://127.0.0.1:{server.server_port}/", token=lambda: "t0ken")
        assert mlflow.experiment("svc-mlops/x") == "7" and mlflow.start("7", "n", {"a": "b"}) == ("r", "7/r/artifacts")
        mlflow.store("7/r/artifacts", "model/model.txt", b"tree")
        with pytest.raises(mlflow_runs.MlflowError, match="403") as refused:
            mlflow.store("7/r/artifacts", "refused", b"")
    finally:
        server.shutdown()
    assert "t0ken" not in str(refused.value) and {h[2] for h in heard} == {"Bearer t0ken"}
    assert [h[:2] for h in heard][0] == ("GET", "/api/2.0/mlflow/experiments/get-by-name?experiment_name=svc-mlops%2Fx")
    assert ("PUT", "/api/2.0/mlflow-artifacts/artifacts/7/r/artifacts/model/model.txt", "Bearer t0ken", b"tree") in heard
