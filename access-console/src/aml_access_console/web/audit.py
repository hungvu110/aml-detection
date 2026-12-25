"""The Decision audit page (doc 14 s9, phase 4a): what OPA answered Unity Catalog, from the decision logs it sends the console.

GET /ui/audit   admins and auditors. Filters: user (part of the e-mail), resource (part of catalog.schema.table), privilege,
                answer and period; newest first, at most LIMIT rows. Each row links to the Access check with the same question,
                to ask the OPA of now.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, Response

from aml_access_console.decisions import Decision
from aml_access_console.store import DecisionQuery

LIMIT = 200
log = logging.getLogger("aml_access_console")
PERIODS = {1: "last hour", 24: "last 24 hours", 168: "last 7 days", 720: "last 30 days", 2160: "last 90 days"}
RESULTS = {"all": None, "allow": True, "deny": False}


def check_link(d: Decision) -> str:
    """The Access check of the same question (web/ui.py /ui/check)."""
    resource = d.resource
    names = {p.get("type"): p.get("name", "") for p in resource.get("parents", [])}
    names[resource.get("type")] = resource.get("name", "")
    args = {"principal": d.principal, "privilege": d.privilege}
    if resource.get("type") == "EXTERNAL_LOCATION":
        args["location"] = names.get("EXTERNAL_LOCATION", "")
    elif resource.get("type") == "METASTORE":
        args["metastore"] = "true"
    else:
        args.update({k.lower(): names[k] for k in ("CATALOG", "SCHEMA", "TABLE") if names.get(k)})
    return "/ui/check?" + urlencode(args)


def mount_audit(app: FastAPI, store, render, signed_in, privileges: list[str]) -> None:
    @app.get("/ui/audit", response_class=HTMLResponse)
    def audit(request: Request, principal: str = "", resource: str = "", privilege: str = "", result: str = "all",
              hours: int = 24) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        hours = hours if hours in PERIODS else 24
        result = result if result in RESULTS else "all"
        query = DecisionQuery(since=datetime.now(timezone.utc) - timedelta(hours=hours), principal=principal.strip()[:320],
                              resource=resource.strip()[:200], privilege=privilege.strip()[:64],
                              allowed=RESULTS[result], limit=LIMIT)
        problem, rows = "", []
        try:
            rows = [{"d": d, "check": check_link(d)} for d in store.search_decisions(query)]
        except Exception:  # noqa: BLE001 - the page says so instead of failing
            log.exception("Decision audit: cannot read decision_log")
            problem = "The decision logs cannot be read now (database unavailable)."
        asked = {"principal": principal, "resource": resource, "privilege": privilege, "result": result, "hours": hours}
        return render(request, "audit.html", user, rows=rows, asked=asked, periods=PERIODS, limit=LIMIT,
                      privileges=privileges, problem=problem, utc=timezone.utc)
