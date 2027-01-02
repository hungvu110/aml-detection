"""The approval of models (web/models.py, doc 07): who sees the page, who concludes, and what stops a conclusion. Postgres, MLflow and MinIO are real in
deploy/images/mlflow/e2e."""
import dataclasses
import json
import sys
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from fastapi.testclient import TestClient

from aml_access_console import models
from aml_access_console.app import create_app
from aml_access_console.web.models import can_conclude, readable
from aml_access_console.web.oidc import Oidc
from aml_access_console.web.ui import UiSettings

sys.path.insert(0, str(Path(__file__).parent))
from test_ui import CONFIG, FakeKeycloak, sign_in  # noqa: E402

SHA, REPORT = "a" * 64, "It **did not pass**: 78.2% <script>alert(1)</script>"
REASON = "Seen and accepted for the trial beside the rules."


class Approvals:
    def __init__(self):
        self.rows = [{"model_id": "transfer_model", "version": 1, "status": "SUBMITTED", "developer": "analyst1", "validator": None, "artifact_sha256": SHA, "mlflow_run_id": "r1",
                      "report_uri": None, "validated_at": None}]
        self.concluded, self.refuses = [], ""

    def versions(self):
        return [dict(r) for r in self.rows]

    def conclude(self, *given):
        if self.refuses:
            raise models.ApprovalError(self.refuses)
        self.concluded.append(given)
        self.rows[0].update(status=given[3], validator=given[0], report_uri=given[4])


class Submissions:
    def __init__(self):
        self.now = models.Submission(SHA, REPORT, {})

    def get(self, run_id):
        if self.now is None:
            raise models.ApprovalError("MLflow answered 404 for the run r1")
        return self.now


class Writer:
    bucket = "aml-evidence"

    def __init__(self):
        self.client, self.kept, self.broken = self, {}, False

    def put_object(self, bucket, path, body, length, content_type):
        if self.broken:
            raise OSError("disk full")
        self.kept[path] = json.loads(body.read(length))


@pytest.fixture
def page(store, keypair):
    kc, writer = FakeKeycloak(keypair[0]), Writer()
    public = serialization.load_pem_public_key(keypair[1])
    settings = UiSettings(oidc=Oidc(CONFIG, post_form=kc.post_form, signing_key=lambda token: public), session_key="k" * 32, cookie_secure=False, ask_opa=lambda *a: False,
                          models=models.ModelApproval(Approvals(), Submissions(), models.Evidence(writer)))
    client = TestClient(create_app(store, keypair[0], "tok", ui=settings), base_url="https://testserver")

    def enter(name="validator1", *groups):
        client.cookies.clear()
        kc.groups, kc.claims = list(groups or ("grp_validator",)), {"preferred_username": name, "email": f"{name}@aml.local"}
        return sign_in(client, kc, "/ui/models")[0]

    def send(decision="VALIDATED", reason=REASON, **change):
        text = client.get("/ui/models").text
        csrf = text.split('name="csrf" value="')[1].split('"')[0] if 'name="csrf"' in text else ""
        form = {"csrf": csrf, "model": "transfer_model", "version": "1", "model_sha": SHA, "report_sha": models.Submission(SHA, REPORT, {}).report_sha256, "decision": decision, "reason": reason}
        return client.post("/ui/models/conclude", data={**form, **change}, follow_redirects=False)

    return client, enter, send, settings.models, writer


def test_a_validator_reads_the_report_and_concludes_under_their_own_name(page):
    client, enter, send, approval, writer = page
    assert enter().headers["location"] == "/ui/models"
    text = client.get("/ui/models").text
    assert "is the one that was submitted" in text and "did not pass" in text and "<script>alert(1)" not in text and "Validate: it may run" in text
    answer = send()
    assert answer.status_code == 303 and answer.headers["location"] == "/ui/models?model=transfer_model&version=1"
    [(path, kept)] = writer.kept.items()
    assert approval.approvals.concluded == [("validator1", "transfer_model", 1, "VALIDATED", f"s3://aml-evidence/{path}")] and path.startswith("model-validation/transfer_model/v1/")
    assert (kept["validator"], kept["developer"], kept["decision"], kept["reason"], kept["artifact_sha256"]) == ("validator1", "analyst1", "VALIDATED", REASON, SHA)
    after = client.get("/ui/models").text
    assert "validator1 concluded" in after and "Validate: it may run" not in after
    assert send().status_code in (403, 409) and len(approval.approvals.concluded) == 1          # once


def test_a_rejection_is_a_conclusion_too(page):
    _, enter, send, approval, _ = page
    enter()
    assert send("REJECTED").status_code == 303 and approval.approvals.concluded[0][3] == "REJECTED"


def test_a_validator_sees_nothing_else_of_the_console(page):
    client, enter, *_ = page
    enter()
    for path in ("/ui", "/ui/policies", "/ui/review", "/ui/audit", "/ui/users", "/ui/draft"):
        assert client.get(path, follow_redirects=False).status_code == 403, path
    assert "Policies" not in client.get("/ui/models").text


@pytest.mark.parametrize("name, groups, sees", [("admin1", ("grp_admin",), True), ("auditor1", ("grp_auditor",), True), ("both", ("grp_admin", "grp_validator"), True),
                                                ("mlro1", ("grp_mlro",), False), ("analyst1", ("grp_analyst",), False)])
def test_nobody_else_concludes(page, name, groups, sees):
    client, enter, send, approval, writer = page
    enter(name, *groups)
    shown = client.get("/ui/models", follow_redirects=False)
    assert (shown.status_code == 200) is sees and "Validate: it may run" not in shown.text
    csrf = "x"
    assert send(csrf=csrf).status_code == 403 and not approval.approvals.concluded and not writer.kept


def test_the_developer_does_not_conclude_on_their_own_model(page):
    client, enter, send, approval, _ = page
    enter("analyst1", "grp_validator", "grp_analyst")
    assert "You are the developer" in client.get("/ui/models").text
    approval.approvals.refuses = "model_gov refused: transition SUBMITTED -> VALIDATED not allowed"          # the page hides the form, Postgres holds the rule
    assert send(csrf="").status_code == 403 and not approval.approvals.concluded


@pytest.mark.parametrize("change, words", [({"reason": "ok"}, "Say why"), ({"model_sha": "b" * 64}, "not the one that was submitted"), ({"report_sha": "c" * 64}, "The report changed"),
                                           ({"version": "2"}, "does not wait")])
def test_what_does_not_fit_is_not_concluded(page, change, words):
    _, enter, send, approval, writer = page
    enter()
    answer = send(**change)
    assert answer.status_code == 409 and words in answer.text and not approval.approvals.concluded and not writer.kept


def test_a_file_that_was_changed_or_cannot_be_read_stops_everybody(page):
    client, enter, send, approval, _ = page
    enter()
    good = approval.submissions.now
    for now, words in ((dataclasses.replace(good, model_sha256="d" * 64), "is not the one that was submitted"), (None, "Without the report and the file nobody can conclude")):
        approval.submissions.now = now
        text = client.get("/ui/models").text
        assert words in text and "Validate: it may run" not in text
    approval.submissions.now = good
    text = client.get("/ui/models").text
    csrf = text.split('name="csrf" value="')[1].split('"')[0]
    approval.submissions.now = dataclasses.replace(good, model_sha256="d" * 64)          # changed after the page was shown
    answer = send(csrf=csrf)
    assert answer.status_code == 409 and "not the one that was submitted" in answer.text and not approval.approvals.concluded


def test_without_the_evidence_there_is_no_conclusion_and_the_reason_is_not_lost(page):
    _, enter, send, approval, writer = page
    enter()
    writer.broken = True
    answer = send()
    assert answer.status_code == 409 and "nothing was concluded" in answer.text and REASON in answer.text and not approval.approvals.concluded


def test_a_form_without_its_token_is_refused(page):
    _, enter, send, approval, _ = page
    enter()
    assert send(csrf="wrong").status_code == 403 and send(decision="ACTIVE").status_code == 403 and not approval.approvals.concluded


def test_the_report_is_shown_as_it_was_meant_and_can_add_nothing_to_the_page():
    html = str(readable("""# A <model>

It **did not pass**, see `a<b`.
Second line.

| | Needed |
|---|---|
| Cases | **78%** <img src=x onerror=alert(1)> |

- one
- two
  goes on

### Not [a link](javascript:alert(1))"""))
    assert html.split("\n")[0] == "<h2>A &lt;model&gt;</h2>" and "<b>did not pass</b>, see <code>a&lt;b</code>" in html
    assert "<table><tr><th></th><th>Needed</th></tr><tr><td>Cases</td><td><b>78%</b> &lt;img src=x onerror=alert(1)&gt;</td></tr></table>" in html
    assert "<li>one</li><li>two\n  goes on</li>" in html and "<h3>Not [a link](javascript:alert(1))</h3>" in html and "<img" not in html and "<a" not in html


def test_who_may_conclude():
    assert can_conclude({"name": "v", "groups": ["grp_validator"]}) and not can_conclude({"name": "", "groups": ["grp_validator"]})
    assert not can_conclude({"name": "a", "groups": ["grp_validator", "grp_admin"]})
