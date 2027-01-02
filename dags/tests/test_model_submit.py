"""What model_submit.py does with MLflow and Postgres; the real ones are in deploy/images/mlflow/e2e."""
import hashlib
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common import model_submit as S  # noqa: E402

TEXT = b"tree\n"
SHA = hashlib.sha256(TEXT).hexdigest()
RUN = {"info": {"run_id": "r2", "status": "FINISHED", "artifact_uri": "mlflow-artifacts:/7/r2/artifacts"},
       "data": {"tags": [{"key": "airflow_run_id", "value": "manual__1"}, {"key": "model_sha256", "value": SHA}]}}


class Mlflow:
    def __init__(self, runs=(RUN,), text=TEXT, versions=(), has_model=True):
        self.runs, self.text, self.versions, self.has_model, self.asked = list(runs), text, list(versions), has_model, []

    def call(self, method, path, body=None):
        return self.text if path.endswith("model.txt") else json.dumps({"model_sha256": SHA, "learnt_from": {"rows": 9, "sha256": "f"}}).encode()

    def api(self, method, name, body=None):
        self.asked.append(name.split("?")[0])
        if name.startswith("registered-models/get") and not self.has_model:
            raise S.SubmitError("MLflow, GET registered-models/get: 404 none")
        return {"experiments/get-by-name": {"experiment": {"experiment_id": "7"}}, "runs/search": {"runs": self.runs}, "model-versions/search": {"model_versions": self.versions},
                "model-versions/create": {"model_version": {"version": "3"}}}.get(name.split("?")[0], {})


class TrainedTest(unittest.TestCase):
    def test_the_last_training_that_ended_well_counts(self):
        failed = {**RUN, "info": {**RUN["info"], "run_id": "r3", "status": "FAILED"}}
        self.assertEqual(S.trained(Mlflow([failed, RUN]), "manual__1")["info"]["run_id"], "r2")

    def test_without_one_or_with_that_of_another_run_there_is_nothing_to_submit(self):
        for runs in ([], [{**RUN, "info": {**RUN["info"], "status": "RUNNING"}}], [{**RUN, "data": {"tags": []}}]):
            with self.assertRaisesRegex(S.SubmitError, "no finished run"):
                S.trained(Mlflow(runs), "manual__1")
        with self.assertRaisesRegex(S.SubmitError, "quote"):
            S.trained(Mlflow(), "x' or '1")


class HashTest(unittest.TestCase):
    def test_the_hash_is_that_of_the_file_as_it_is_now(self):
        self.assertEqual(S.checked_hash(Mlflow(), RUN)[0], SHA)

    def test_a_file_that_was_changed_after_the_training_is_refused(self):
        with self.assertRaisesRegex(S.SubmitError, "not the file that was trained"):
            S.checked_hash(Mlflow(text=b"another tree\n"), RUN)
        other = {**RUN, "data": {"tags": [{"key": "model_sha256", "value": "0" * 64}]}}
        with self.assertRaisesRegex(S.SubmitError, "not the file that was trained"):
            S.checked_hash(Mlflow(), other)


class VersionTest(unittest.TestCase):
    def test_a_run_gets_one_version_and_the_model_is_made_the_first_time(self):
        first, again = Mlflow(has_model=False), Mlflow(versions=[{"version": "1"}])
        self.assertEqual((S.version_of(first, RUN, SHA), S.version_of(again, RUN, SHA)), ("3", "1"))
        self.assertIn("registered-models/create", first.asked)
        self.assertNotIn("model-versions/create", again.asked)


class MainTest(unittest.TestCase):
    def test_with_submit_off_nothing_is_made_anywhere(self):
        mlflow, connection = Mlflow(), mock.MagicMock()
        with mock.patch.dict("os.environ", {"MLFLOW_URI": "http://m"}), mock.patch.object(S, "Mlflow", return_value=mlflow), mock.patch.object(S, "token", return_value="t"), \
                mock.patch.object(S, "connect", return_value=connection), mock.patch.object(S, "same_as", return_value=[(1, "VALIDATED")]), mock.patch.object(S, "submit") as submit:
            self.assertEqual(S.main("manual__1", False, "analyst1"), {"submitted": False, "model_sha256": SHA, "same_as": [1]})
        submit.assert_not_called()
        self.assertEqual(mlflow.asked, ["experiments/get-by-name", "runs/search"])
        connection.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
