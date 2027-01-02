"""The approval of models (document 07): the validator reads what the developer submitted and concludes, VALIDATED or REJECTED.

GET  /ui/models            the versions; of the chosen one the developer's report, and whether the file in MLflow is the one that was submitted
POST /ui/models/conclude   a validator concludes, with a reason. The conclusion goes to aml-evidence first and then into model_gov, which keeps its address

Who concludes: whose role in the console is validator (views.console_role), under the name of their sign-in with Keycloak. Who is also an administrator, an auditor or the MLRO has
that role and not this one, so they do not conclude. Administrators and auditors read, and a validator sees nothing else of the console (web/ui.py). Nothing here makes a model
active.
"""

from __future__ import annotations

import hmac
import logging
import re
from datetime import datetime, timezone

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from markupsafe import Markup, escape

from aml_access_console.models import ApprovalError
from aml_access_console.web.views import console_role

DECISIONS = ("VALIDATED", "REJECTED")
LEAST_REASON, MOST_REASON = 20, 2000
log = logging.getLogger("aml_access_console")


def _inline(text: str) -> str:
    """Escaped first: the report is a file that a job wrote, and nothing in it may become a part of this page but what is made here."""
    text = str(escape(text))
    text = re.sub(r"`([^`]+)`", r"<code>\1</code>", text)
    return re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", text)


def readable(report: str) -> Markup:
    """The little of Markdown that a report uses: headings, tables, lists, paragraphs, bold and code. Anything else is shown as it is written."""
    html = []
    for block in re.split(r"\n\s*\n", report.strip()):
        lines = block.split("\n")
        if heading := re.fullmatch(r"(#{1,3}) (.+)", block):
            html.append(f"<h3>{_inline(heading[2])}</h3>" if len(heading[1]) > 1 else f"<h2>{_inline(heading[2])}</h2>")
        elif len(lines) > 1 and all(line.startswith("|") for line in lines) and re.fullmatch(r"[|\s:-]+", lines[1]):
            rows = [[_inline(cell.strip()) for cell in line.strip("|").split("|")] for line in (lines[0], *lines[2:])]
            head = "".join(f"<th>{cell}</th>" for cell in rows[0]) if any(rows[0]) else ""
            html.append("<table>" + (f"<tr>{head}</tr>" if head else "") + "".join("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows[1:]) + "</table>")
        elif all(line.startswith(("- ", "  ")) for line in lines):
            html.append("<ul>" + "".join(f"<li>{_inline(item)}</li>" for item in re.split(r"\n?^- ", block, flags=re.MULTILINE) if item) + "</ul>")
        else:
            html.append(f"<p>{_inline(block)}</p>")
    return Markup("\n".join(html))


def can_conclude(user: dict) -> bool:
    return console_role(user.get("groups", [])) == "validator" and bool(user.get("name"))


def mount_models(app: FastAPI, settings, render, signed_in) -> None:
    def page(request: Request, user: dict, model: str = "", version: int = 0, problem: str = "", status_code: int = 200, reason: str = "") -> Response:
        approval = settings.models
        versions, chosen, submission, concluded, unread = [], None, None, None, ""
        if approval is None:
            problem = problem or "The approval of models is not configured."
        else:
            try:
                versions = approval.approvals.versions()
            except ApprovalError as error:
                problem = problem or str(error)
            chosen = next((v for v in versions if (v["model_id"], v["version"]) == (model, version)), versions[0] if versions and not model else None)
            if chosen and chosen["mlflow_run_id"]:
                try:
                    with approval.one_of_few():
                        concluded = approval.evidence.get(chosen["report_uri"]) if chosen["report_uri"] else None
                        submission = approval.submissions.get(chosen["mlflow_run_id"])
                except ApprovalError as error:
                    unread = str(error)
        same_file = submission is not None and hmac.compare_digest(submission.model_sha256, chosen["artifact_sha256"])
        own = chosen is not None and chosen["developer"] == user.get("name")
        return render(request, "models.html", user, versions=versions, chosen=chosen, submission=submission, report=readable(submission.report) if submission else "", same_file=same_file, concluded=concluded, unread=unread, own=own, problem=problem, reason=reason,
                      can_conclude=can_conclude(user), may_now=can_conclude(user) and same_file and not own and chosen["status"] == "SUBMITTED",
                      least=LEAST_REASON, most=MOST_REASON, status_code=status_code)

    @app.get("/ui/models", response_class=HTMLResponse)
    def show(request: Request, model: str = "", version: int = 0) -> Response:
        user = signed_in(request)
        return user if isinstance(user, Response) else page(request, user, model, version)

    @app.post("/ui/models/conclude")
    def conclude(request: Request, csrf: str = Form(""), model: str = Form(""), version: int = Form(0), model_sha: str = Form(""), report_sha: str = Form(""),
                 decision: str = Form(""), reason: str = Form("")) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        if not can_conclude(user) or not hmac.compare_digest(csrf, user.get("csrf", "")) or decision not in DECISIONS or settings.models is None:
            return render(request, "denied.html", user, status_code=403)
        reason = " ".join(reason.split())

        def refuse(why: str) -> Response:
            return page(request, user, model, version, why, 409, reason)

        if not LEAST_REASON <= len(reason) <= MOST_REASON:
            return refuse(f"Say why, in {LEAST_REASON} to {MOST_REASON} characters: the reason is kept with the conclusion.")
        approval = settings.models
        try:
            chosen = next((v for v in approval.approvals.versions() if (v["model_id"], v["version"]) == (model, version)), None)
            if chosen is None or chosen["status"] != "SUBMITTED":
                return refuse("This version does not wait for a conclusion (any more).")
            if chosen["developer"] == user["name"]:          # Postgres refuses it too, but then a file with this conclusion would be in the evidence
                return refuse("You are the developer of this version. Another validator must conclude.")
            with approval.one_of_few():
                submission = approval.submissions.get(chosen["mlflow_run_id"])
            if not submission.model_sha256 == chosen["artifact_sha256"] == model_sha:
                return refuse("The file in MLflow is not the one that was submitted, so nothing was concluded. Tell the developer and the administrators.")
            if submission.report_sha256 != report_sha:
                return refuse("The report changed after this page was shown: read it again, then conclude.")
            address = approval.evidence.put({
                "model": model, "version": version, "decision": decision, "reason": reason, "validator": user["name"], "developer": chosen["developer"],
                "at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "artifact_sha256": model_sha, "mlflow_run_id": chosen["mlflow_run_id"], "report_sha256": report_sha, "report": submission.report})
            approval.approvals.conclude(user["name"], model, version, decision, address)
        except ApprovalError as error:
            return refuse(f"{error}.")
        log.info("model %s v%s: %s by %s, %s", model, version, decision, user["name"], address)
        return RedirectResponse(f"/ui/models?model={model}&version={version}", status_code=303)
