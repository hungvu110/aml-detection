"""What model_promote.py does with MLflow and Postgres; the real ones are in deploy/images/mlflow/e2e."""
import hashlib
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common import model_promote as P  # noqa: E402
from aml_common.model_submit import SubmitError  # noqa: E402

TEXT = b"tree\n"
SHA = hashlib.sha256(TEXT).hexdigest()
PLACE = "mlflow-artifacts:/7/r2/artifacts"


def approval(version=2, status="VALIDATED", sha=SHA):
    return P.Approval(version, status, "analyst1", "validator1", sha, "r2", "s3://aml-evidence/x.json")


class Mlflow:
    """Version 3 of the model is the run r2. `done`: what was changed, in order."""
    def __init__(self, text=TEXT, versions=None, champion=None, done=None):
        self.text, self.champion, self.done = text, champion, [] if done is None else done
        self.versions = [{"version": "3", "run_id": "r2", "source": PLACE + "/model"}] if versions is None else versions

    def call(self, method, path, body=None):
        return self.text if path.endswith("model.txt") else json.dumps({"model_sha256": hashlib.sha256(self.text).hexdigest()}).encode()

    def api(self, method, name, body=None):
        name = name.split("?")[0]
        if method == "POST":
            self.done.append((name, body))
            return {}
        aliases = [{"alias": "challenger", "version": "9"}] + ([{"alias": "champion", "version": self.champion}] if self.champion else [])
        return {"runs/get": {"run": {"info": {"run_id": "r2", "artifact_uri": PLACE}, "data": {"tags": [{"key": "model_sha256", "value": hashlib.sha256(self.text).hexdigest()}]}}},
                "model-versions/search": {"model_versions": self.versions}, "registered-models/get": {"registered_model": {"aliases": aliases}}}[name]


class PromoteTest(unittest.TestCase):
    def main(self, rows, wants=True, **mlflow):
        self.done = []
        with mock.patch.dict("os.environ", {"MLFLOW_URI": "http://m"}), mock.patch.object(P, "Mlflow", return_value=Mlflow(done=self.done, **mlflow)), \
                mock.patch.object(P, "token", return_value="t"), mock.patch.object(P, "connect"), mock.patch.object(P, "approvals", return_value=rows), \
                mock.patch.object(P, "activate", side_effect=lambda _, version, sha: self.done.append(("activate", version, sha))):
            return P.main(2, wants, "admin1")

    def steps(self):
        return [step[0] for step in self.done]

    def test_a_validated_version_becomes_active_and_only_then_champion(self):
        said = self.main([approval()])
        self.assertEqual(self.done[0], ("activate", 2, SHA))
        self.assertEqual(self.steps(), ["activate", "model-versions/set-tag", "registered-models/alias"])
        self.assertEqual(self.done[1][1], {"name": "transfer_model", "version": "3", "key": "activated_by", "value": "admin1"})
        self.assertEqual(self.done[2][1], {"name": "transfer_model", "alias": "champion", "version": "3"})
        self.assertEqual(said, {"activated": True, "version": 2, "mlflow_version": "3", "steps_down": None, "champion_before": None, "model_sha256": SHA})

    def test_with_activate_off_it_checks_everything_and_changes_nothing(self):
        said = self.main([approval(1, "ACTIVE"), approval()], wants=False, champion="1")
        self.assertEqual((said["activated"], said["steps_down"], said["champion_before"], self.done), (False, 1, "1", []))

    def test_what_was_not_validated_is_refused_before_anything_else(self):
        for status in ("DRAFT", "SUBMITTED", "REJECTED"):
            with self.assertRaisesRegex(P.PromoteError, status):
                self.main([approval(status=status)])
            self.assertEqual(self.done, [])

    def test_a_version_that_is_not_there_is_refused(self):
        with self.assertRaisesRegex(P.PromoteError, "no version 2"):
            self.main([approval(1, "ACTIVE")])

    def test_a_file_that_is_not_the_one_that_was_judged_is_refused(self):
        """Also when the file, its manifest and the tag of the run were all changed together, so that MLflow agrees with itself."""
        for wants in (True, False):
            with self.assertRaisesRegex(P.PromoteError, "not the file that was validated"):
                self.main([approval()], wants, text=b"another tree\n")
            self.assertEqual(self.done, [])

    def test_the_version_in_mlflow_must_be_the_run_that_was_judged(self):
        for versions in ([], [{"version": "3", "run_id": "r2", "source": "mlflow-artifacts:/7/r9/artifacts/model"}]):
            with self.assertRaisesRegex(P.PromoteError, "no version of transfer_model"):
                self.main([approval()], versions=versions)
            self.assertEqual(self.done, [])

    def test_a_try_that_ended_between_the_two_only_moves_the_alias(self):
        self.main([approval(status="ACTIVE")], champion="1")
        self.assertEqual(self.steps(), ["model-versions/set-tag", "registered-models/alias"])

    def test_the_second_time_nothing_changes(self):
        self.main([approval(status="ACTIVE")], champion="3")
        self.assertEqual(self.done, [])

    def test_a_version_that_stepped_down_can_come_back(self):
        said = self.main([approval(status="RETIRED"), approval(3, "ACTIVE")], champion="4")
        self.assertEqual((self.steps()[0], said["steps_down"]), ("activate", 3))

    def test_when_postgres_refuses_the_alias_stays(self):
        done = []
        with mock.patch.dict("os.environ", {"MLFLOW_URI": "http://m"}), mock.patch.object(P, "Mlflow", return_value=Mlflow(done=done)), mock.patch.object(P, "token"), \
                mock.patch.object(P, "connect") as connect, mock.patch.object(P, "approvals", return_value=[approval()]), mock.patch.object(P, "activate", side_effect=RuntimeError("no")):
            with self.assertRaises(RuntimeError):
                P.main(2, True)
        self.assertEqual(done, [])
        connect.return_value.close.assert_called_once()

    def test_a_manifest_that_does_not_fit_the_file_is_refused_by_the_check_of_the_submission(self):
        mlflow = Mlflow()
        mlflow.call = lambda method, path, body=None: TEXT if path.endswith("model.txt") else json.dumps({"model_sha256": "0" * 64}).encode()
        with self.assertRaises(SubmitError):
            P.checked_version(mlflow, approval())


if __name__ == "__main__":
    unittest.main()
