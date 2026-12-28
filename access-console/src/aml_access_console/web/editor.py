"""The editor of the console (doc 14 s6, phase 3b): admins change grants, location grants and denies; Apply makes a version.

GET  /ui/draft                  the admin's draft: its entries, the forms, the checks (G1-G5), the diff with live, Apply
POST /ui/draft/open             start a draft from the live version (kept if one exists)
POST /ui/draft/restore          start a draft from an older version (rollback: Apply writes it again as a new version)
POST /ui/draft/{kind}           kind = grants | location_grants | denies; action = save (add, or replace `replace`) | remove
POST /ui/draft/discard          drop the draft
POST /ui/draft/apply            run the checks again, then write the version (based_on: Conflict if another Apply came first)

Only role admin (grp_admin) reaches these; every POST needs the session's CSRF token. A draft is one row per admin, in
Postgres, so it survives a restart and never reaches OPA. Roles and their members are not edited here: they come from Keycloak.
"""

from __future__ import annotations

import hmac
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone

from fastapi import FastAPI, Form, Request
from fastapi.responses import RedirectResponse, Response
from starlette.concurrency import run_in_threadpool

from aml_access_console.policy import PolicyContent, PolicyError, parse
from aml_access_console.store import Conflict
from aml_access_console.web import checks as draft_checks
from aml_access_console.web import views

log = logging.getLogger("aml_access_console")
KINDS = ("grants", "location_grants", "denies")
LOCAL_OFFSET = "+07:00"     # a bare date in a form is midnight in Hanoi
MIN_REASON = 10             # characters: "why" is recorded in the version and read by the auditor
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass
class EditorMetrics:
    applies_total: int = 0
    sensitive_changes_total: int = 0
    refused_total: int = 0


def _words(text: str) -> list[str]:
    return [w for w in re.split(r"[,\s]+", text.strip()) if w]


def _names(text: str) -> list[str]:
    """Users and groups: split on commas only (a Keycloak group name may hold spaces)."""
    return [w.strip() for w in str(text).split(",") if w.strip()]


def _when(text: str) -> str | None:
    text = text.strip()
    if not text:
        return None
    return f"{text}T00:00:00{LOCAL_OFFSET}" if _DATE.match(text) else text


def entry_from_form(kind: str, form: dict) -> dict:
    """The JSON of one entry from the fields of its form (policy.parse then validates the whole draft)."""
    privileges = form.get("privileges") or []
    # Who: Keycloak users and groups (doc 14 s16.7); a role is kept only when the form still sends one (an older entry),
    # and the model and the guards then refuse it.
    who = {k: _names(form.get(k, "")) for k in ("users", "groups") if _names(form.get(k, ""))}
    if form.get("role") and not who:   # an older entry left as it is; once people are named the role goes
        who["role"] = form["role"]
    place = {k: _words(str(form.get(k, ""))) for k in ("tables", "columns") if _words(str(form.get(k, "")))}
    if kind == "grants":
        entry = {**who, "catalogs": _words(form.get("catalogs", "")), "schema": form.get("schema", "").strip() or "*",
                 **place, "privileges": privileges}
    elif kind == "location_grants":
        entry = {**who, "locations": _words(form.get("locations", "")), "privileges": privileges}
    else:
        but = {k: _names(form.get(k, "")) for k in ("except_users", "except_groups") if _names(form.get(k, ""))}
        older = {} if who or but else {k: form[k] for k in ("roles", "except_roles") if form.get(k)}
        entry = {"name": form.get("name", "").strip(), "why": form.get("why", "").strip(), **who, **but, **older,
                 "catalogs": _words(form.get("catalogs", "")), "schema": form.get("schema", "").strip() or "*",
                 **place, "privileges": ["*"] if "*" in privileges else privileges}
    if kind != "denies":
        for field in ("valid_from", "valid_until"):
            value = _when(form.get(field, ""))
            if value:
                entry[field] = value
    return entry


def edit(content: PolicyContent, kind: str, action: str, entry: dict | None, target: str = "") -> PolicyContent:
    """A new content with one entry added, replaced (target = its entry_id) or removed. Raises PolicyError."""
    if kind not in KINDS:
        raise PolicyError(f"unknown kind {kind!r}")
    data = content.to_data()
    rows = list(data.get(kind, []))
    if target:
        index = next((i for i, row in enumerate(rows) if views.entry_id(row) == target), None)
        if index is None:
            raise PolicyError("that entry is no longer in the draft (the page was stale): reload it")
        del rows[index]
        if action == "save" and entry is not None:
            rows.insert(index, entry)
    elif action == "save" and entry is not None:
        rows.append(entry)
    else:
        raise PolicyError("nothing to change")
    return parse({**data, kind: rows})


def restored(live: PolicyContent, old: PolicyContent) -> PolicyContent:
    """A rollback: the grants, location grants and denies of an old version, with the roles and role sources of the live one
    (those come from Keycloak and are not edited here). Raises PolicyError when an old entry names a role that is gone."""
    data = {**old.to_data(), "roles": live.roles}
    data.pop("role_sources", None)
    if live.role_sources is not None:
        data["role_sources"] = live.to_data()["role_sources"]
    return parse(data)


def mount_editor(app: FastAPI, store, cache, settings, render, signed_in) -> EditorMetrics:
    """`render` and `signed_in` are those of ui.mount_ui; the counters returned go to /metrics."""
    metrics = EditorMetrics()

    def admin(request: Request, csrf: str | None = None) -> dict | Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        # No e-mail, no editing: the draft, G3 and the version's author all key on it.
        refused = user["role"] != "admin" or not user.get("email") or \
            (csrf is not None and not hmac.compare_digest(csrf, user.get("csrf", "")))
        if refused:
            return render(request, "denied.html", user, status_code=403)
        return user

    def lockout():
        """G2's replay of last week's machine questions (web/lockout.py), or None when it is not configured."""
        if settings.lockout is None:
            return None
        return lambda live, draft_moments: settings.lockout(store, live, draft_moments, draft_moments[0][0])

    def membership(live) -> dict[str, list[str]]:
        snapshot = store.latest_snapshot() if live.content.role_sources else None
        return draft_checks.membership_roles(live.content, snapshot.membership if snapshot else {})

    def maps() -> dict:
        """The Keycloak users and groups of the last snapshot (doc 14 s16.7)."""
        snapshot = store.latest_snapshot()
        return (snapshot.directory if snapshot else None) or {"users": {}, "groups": {}}

    def page(request: Request, user: dict, problem: str = "", status_code: int = 200, edit_target: str = "") -> Response:
        live = store.live()
        draft = store.get_draft(user["email"])
        result = None
        if draft is not None and live is not None:
            result = draft_checks.check_draft(live.content, draft.content, user["email"], membership(live),
                                              settings.golden, lockout=lockout(), maps=maps())
        rows = {kind: [{**row, "id": views.entry_id(row)} for row in draft.content.to_data().get(kind, [])]
                for kind in KINDS} if draft else {}
        editing = next(({"kind": kind, **row} for kind in KINDS for row in rows.get(kind, []) if row["id"] == edit_target),
                       None)
        now = datetime.now(timezone.utc)
        return render(request, "draft.html", user, live=live, draft=draft, checks=result, rows=rows, problem=problem,
                      roles=sorted(draft.content.roles) if draft else [], privileges=settings.privileges,
                      users=sorted(maps()["users"]), groups=sorted(maps()["groups"]),
                      editing=editing, ending=views.ending(draft.content, now) if draft else None,
                      stale=bool(draft and live and draft.based_on != live.version), status_code=status_code)

    @app.get("/ui/draft")
    def show(request: Request, edit: str = "") -> Response:
        user = admin(request)
        return user if isinstance(user, Response) else page(request, user, edit_target=edit)

    @app.post("/ui/draft/open")
    def open_draft(request: Request, csrf: str = Form("")) -> Response:
        user = admin(request, csrf)
        if isinstance(user, Response):
            return user
        live = store.live()
        if live is None:
            return page(request, user, "There is no live version to start from.", 409)
        if store.get_draft(user["email"]) is None:
            store.save_draft(user["email"], live.version, live.content)
        return RedirectResponse("/ui/draft", status_code=303)

    @app.post("/ui/draft/restore")
    def restore(request: Request, csrf: str = Form(""), version: int = Form(0)) -> Response:
        user = admin(request, csrf)
        if isinstance(user, Response):
            return user
        live, old = store.live(), store.get_version(version)
        if live is None or old is None:
            return page(request, user, f"Version {version} does not exist.", 404)
        try:
            content = restored(live.content, old.content)
        except PolicyError as error:
            return page(request, user, f"v{version} cannot be restored: {_plain(str(error))}", 409)
        store.save_draft(user["email"], live.version, content)
        return RedirectResponse("/ui/draft", status_code=303)

    @app.post("/ui/draft/discard")
    def discard(request: Request, csrf: str = Form("")) -> Response:
        user = admin(request, csrf)
        if isinstance(user, Response):
            return user
        store.drop_draft(user["email"])
        return RedirectResponse("/ui/policies", status_code=303)

    @app.post("/ui/draft/apply")
    def apply(request: Request, csrf: str = Form(""), reason: str = Form(""), confirm: bool = Form(False),
              confirm_labels: bool = Form(False), draft_sha: str = Form("")) -> Response:
        user = admin(request, csrf)
        if isinstance(user, Response):
            return user
        live, draft = store.live(), store.get_draft(user["email"])
        if draft is None or live is None:
            return page(request, user, "There is no draft to apply.", 409)
        if not hmac.compare_digest(draft_sha, draft.content.sha256()):
            # Apply what was reviewed, nothing else: the draft changed (in another tab) after this page was shown.
            metrics.refused_total += 1
            return page(request, user, "The draft changed after this page was shown: read the checks again, then Apply.",
                        409)
        result = draft_checks.check_draft(live.content, draft.content, user["email"], membership(live), settings.golden,
                                          lockout=lockout(), maps=maps())
        reason = reason.strip()
        problem = ""
        if not result.changed:
            problem = "The draft does not change anything."
        elif result.blocked:
            problem = "Apply is blocked: " + "; ".join(result.blocked)
        elif len(reason) < MIN_REASON:
            problem = f"Write why (at least {MIN_REASON} characters): it is kept with the version."
        elif result.needs_confirmation and not confirm:
            problem = "Tick the confirmation: a machine identity loses a right it needs (G2)."
        elif result.sensitive and not confirm_labels:
            problem = "Tick the confirmation: this touches aml_labels (G5)."
        if problem:
            metrics.refused_total += 1
            return page(request, user, problem, 409)
        detail = {"sensitive": result.sensitive, "golden": f"{result.golden_total - len(result.golden_wrong)}/"
                                                           f"{result.golden_total}", "impact": result.impact}
        try:
            version = store.add_version(draft.content, user["email"], reason, draft.based_on, detail=detail)
        except Conflict:
            current = store.live()
            return page(request, user, f"Version {current.version} was applied by {current.created_by} after you started "
                                       f"from version {draft.based_on}. Discard this draft and start again from the live "
                                       "version, so that their change is not lost.", 409)
        store.drop_draft(user["email"])
        metrics.applies_total += 1
        metrics.sensitive_changes_total += int(result.sensitive)
        log.info("version %s applied by %s (sensitive=%s, golden %s)", version.version, user["email"], result.sensitive,
                 detail["golden"])
        cache.get()  # build the new bundle now: OPA takes it at its next pull, within seconds
        return RedirectResponse(f"/ui/history?applied={version.version}", status_code=303)

    @app.post("/ui/draft/{kind}")
    async def change(request: Request, kind: str) -> Response:
        # Only reading the form is async: the rest reads Postgres and may run opa, so it runs in the thread pool and never
        # blocks the event loop that answers OPA's bundle pulls and the probes.
        form = await request.form()
        fields = {key: form.get(key, "") for key in form.keys()}
        for many in ("privileges", "roles", "except_roles"):
            fields[many] = form.getlist(many)
        return await run_in_threadpool(save_change, request, kind, fields)

    def save_change(request: Request, kind: str, fields: dict) -> Response:
        user = admin(request, str(fields.get("csrf", "")))
        if isinstance(user, Response):
            return user
        if kind not in KINDS:
            return page(request, user, f"Unknown kind {kind!r}.", 404)
        draft = store.get_draft(user["email"])
        if draft is None:
            return page(request, user, "Open a draft first.", 409)
        action = str(fields.get("action", "save"))
        target = str(fields.get("replace", ""))
        try:
            entry = entry_from_form(kind, fields) if action == "save" else None
            content = edit(draft.content, kind, action, entry, target)
        except PolicyError as error:
            return page(request, user, _plain(str(error)), 400, edit_target=target)
        store.save_draft(user["email"], draft.based_on, content)
        return RedirectResponse("/ui/draft", status_code=303)

    return metrics


def _plain(message: str) -> str:
    """pydantic's message without its URLs: what to fix, in one line per error."""
    lines = [line.strip() for line in message.splitlines() if line.strip() and "errors.pydantic.dev" not in line]
    return " · ".join(lines[:6])
