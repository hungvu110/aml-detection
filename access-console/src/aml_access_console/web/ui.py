"""The pages of the console (doc 14 s9) and their sign-in with Keycloak; the editor is in web/editor.py (phase 3b).

/ui            overview: the live version, the revision served, when OPA last pulled, the Keycloak sync
/ui/users      each role: its source in Keycloak and its members; the groups no role reads; Sync now (admins)
/ui/policies   the policies, as Ranger shows them: one per resource, Allow and Deny rows; edited in a draft (web/policies.py)
/ui/history    the versions and the events (import, sync, apply), the diff between two versions, Restore (admins)
/ui/resources  the tree of Unity Catalog (read as the lookup identity) and who may do what on each node (web/resources.py)
/ui/audit      the decisions of OPA (its decision logs, phase 4a): who asked what, the answer, the revision (web/audit.py)
/ui/review     the access review: who can read C3, C4 and C5; the MLRO signs it each quarter; CSV (web/review.py)
/ui/models     the approval of models: a validator concludes on what a developer submitted (web/models.py, doc 07)
/ui/check      ask the real OPA: may this user do this on that resource
/ui/draft      the editor (admins): web/editor.py
/auth/login, /auth/callback, /auth/logout

Only grp_admin and grp_auditor get in (doc 14 s10), grp_mlro to the access review only, and grp_validator to the approval of
models only; the others get 403 after signing in. An auditor only reads. Every POST needs an admin and the session's CSRF token, except the sign-off of the MLRO and the
conclusion of a validator, which need their group.
"""

from __future__ import annotations

import hmac
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware

from aml_access_console.policy import excepts, where, who
from aml_access_console.web import resources as uc_tree
from aml_access_console.web.audit import mount_audit
from aml_access_console.web.review import mount_review
from aml_access_console.web import views
from aml_access_console.web.checks import GoldenUnavailable, membership_roles
from aml_access_console.web.editor import mount_editor
from aml_access_console.web.models import mount_models
from aml_access_console.web.oidc import Oidc, SignInError, new_login
from aml_access_console.web.policies import change_count, mount_policies, policy_key
from aml_access_console.web.resources import TreeCache

TEMPLATES = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))
TEMPLATES.env.filters["who"] = who          # the subjects of a grant or deny: a role, users, groups (doc 14 s16.7)
TEMPLATES.env.filters["excepts"] = excepts
TEMPLATES.env.filters["resource"] = where   # catalog · schema · tables · columns (doc 14 s16.8)

SESSION_HOURS = 8   # at most: the session also ends with the ID token (15 min in the realm aml), so a group change counts soon
NOTICE_SECONDS = 600   # "your form was not carried out" is said within this time of the form, not hours later
# Where each form lives: where to go back when the session ended before it was sent.
FORM_PAGES = (("/ui/draft", "/ui/draft"), ("/ui/policies", "/ui/policies"), ("/ui/review", "/ui/review"),
              ("/ui/models", "/ui/models"), ("/ui/sync", "/ui/users"))
# All that these roles reach. grp_mlro: the access review, its CSV and its sign-off. grp_validator: the approval of models.
ONLY_PAGES = {"mlro": "/ui/review", "validator": "/ui/models"}
PRIVILEGES = ["USE_CATALOG", "USE_SCHEMA", "SELECT", "MODIFY", "BROWSE", "READ_METADATA", "CREATE_TABLE",
              "CREATE_EXTERNAL_TABLE", "OWNER", "MANAGE", "CREATE_CATALOG"]


def _no_golden(_data: dict) -> tuple[int, list[str]]:
    raise GoldenUnavailable("the golden questions are not configured")


@dataclass
class UiSettings:
    oidc: Oidc
    session_key: str
    cookie_secure: bool
    ask_opa: Callable[[str, str, dict], bool | None]   # (e-mail, privilege, resource) -> allow, or None if OPA fails
    # bundle data -> (questions, the `why` of those answered wrong): G1. Not set: Apply stays blocked (fails closed).
    golden: Callable[[dict], tuple[int, list[str]]] = field(default=_no_golden)
    privileges: list[str] = field(default_factory=lambda: list(PRIVILEGES))
    tree: TreeCache = field(default_factory=lambda: TreeCache(None))   # the Resources page; no reader: names of the policy
    matrix: Callable | None = None      # resources.OpaMatrix: who may do what on a node, asked of the real Rego
    policy_dir: Path | None = None      # uc.rego and bootstrap.json (the fixed denies shown on the Resources page)
    lockout: Callable | None = None     # web.lockout.MachineLockout (G2 from the decision logs); None: confirm every loss
    review: Callable | None = None      # web.review.OpaReview: who may read C3-C5, asked of the real Rego
    models: object | None = None        # aml_access_console.models.ModelApproval; None: the page says that it is not configured


def _local(path: str | None) -> str:
    """Only a path of the console's pages: never an absolute URL (no open redirect)."""
    return path if path and path.startswith("/ui") and "//" not in path and "\\" not in path else "/ui"


def mount_ui(app: FastAPI, store, cache, metrics, status, settings: UiSettings) -> None:
    app.add_middleware(SessionMiddleware, secret_key=settings.session_key, session_cookie="aml_access_console",
                       max_age=SESSION_HOURS * 3600, same_site="lax", https_only=settings.cookie_secure)
    oidc = settings.oidc

    def render(request: Request, name: str, user: dict, status_code: int = 200, **context) -> HTMLResponse:
        current = cache.get()  # the revision served now, built if OPA has not asked yet
        banner = {
            "revision": current.revision if current else "none",
            "opa_age": views.age(time.time() - metrics.last_request) if metrics.last_request else "never",
            "opa_ok": bool(metrics.last_request) and time.time() - metrics.last_request < 60,
            # From OPA's status report: the revision it runs. A gap with the one served lasts one pull at most.
            "opa_runs": metrics.opa.active_revision if time.time() - metrics.opa.received_at < 300 else "",
        }
        not_sent = time.time() - request.session.pop("form_not_sent", 0) < NOTICE_SECONDS and name != "denied.html"
        return TEMPLATES.TemplateResponse(request, name, {"user": user, "banner": banner, "page": name,
                                                          "draft_bar": draft_bar(user),
                                                          "form_not_sent": not_sent,
                                                          **context}, status_code=status_code)

    def draft_bar(user: dict | None) -> dict | None:
        """The bar of an admin who has a draft, on every page: "Draft based on v3: 2 changes · Review & Apply"."""
        if not user or user.get("role") != "admin" or not user.get("email"):
            return None
        try:
            draft, live = store.get_draft(user["email"]), store.live()
        except Exception:  # noqa: BLE001 - a page must not fail because the bar cannot be read
            return None
        if draft is None or live is None:
            return None
        return {"based_on": draft.based_on, "changes": change_count(live.content, draft.content),
                "stale": draft.based_on != live.version}

    def signed_in(request: Request) -> dict | Response:
        had_session = bool(request.session)   # empty: no cookie came, as in a POST from another site
        user = request.session.get("user")
        if not user or user.get("expires", 0) < time.time():
            request.session.pop("user", None)
            path = request.url.path
            if request.method != "GET":
                # The sign-in comes back with a GET, which a form's own address refuses (405): go back to the page of the
                # form, and say there that nothing was sent.
                path = next((page for prefix, page in FORM_PAGES if path.startswith(prefix)), "/ui")
                if had_session:   # else a new cookie would replace the live session that SameSite=Lax held back
                    request.session["form_not_sent"] = time.time()
            return RedirectResponse(f"/auth/login?next={path}", status_code=303)
        if user.get("role") is None or not request.url.path.startswith(ONLY_PAGES.get(user["role"], "/")):
            return TEMPLATES.TemplateResponse(request, "denied.html", {"user": user}, status_code=403)
        return user

    @app.get("/ui/draft/{kind}", include_in_schema=False)
    def draft_form_address(kind: str) -> Response:
        """The address of a form of the draft (it takes a POST), opened or reloaded as a page."""
        return RedirectResponse("/ui/draft", status_code=303)

    @app.get("/", include_in_schema=False)
    def root() -> Response:
        return RedirectResponse("/ui", status_code=303)

    @app.get("/auth/login")
    def login(request: Request, next: str = "/ui") -> Response:
        attempt = new_login()
        request.session["login"] = {**attempt, "next": _local(next)}
        return RedirectResponse(oidc.authorize_url(attempt), status_code=303)

    @app.get("/auth/callback")
    def callback(request: Request, code: str = "", state: str = "", error: str = "") -> Response:
        attempt = request.session.pop("login", None)
        if error or not attempt or not code or not hmac.compare_digest(state, attempt.get("state", "")):
            return TEMPLATES.TemplateResponse(request, "error.html", {"user": None, "message":
                                              "The sign-in did not come back as expected. Start it again."},
                                              status_code=400)
        try:
            claims, id_token = oidc.finish(code, attempt)
        except SignInError as failure:
            return TEMPLATES.TemplateResponse(request, "error.html", {"user": None, "message": str(failure)},
                                              status_code=400)
        groups = sorted(g.lstrip("/") for g in claims.get("groups", []))
        request.session["user"] = {
            "email": claims.get("email", ""), "name": claims.get("preferred_username", claims["sub"]), "groups": groups,
            "role": views.console_role(groups), "expires": min(claims["exp"], time.time() + SESSION_HOURS * 3600),
            "csrf": secrets.token_urlsafe(24), "id_token": id_token,
        }
        landing, only = attempt["next"], ONLY_PAGES.get(request.session["user"]["role"], "/")
        if not landing.startswith(only):
            landing = only
        return RedirectResponse(landing, status_code=303)

    @app.get("/auth/logout")
    def logout(request: Request) -> Response:
        id_token = (request.session.get("user") or {}).get("id_token")
        request.session.clear()
        return RedirectResponse(oidc.logout_url(id_token), status_code=303)

    @app.get("/ui", response_class=HTMLResponse)
    def overview(request: Request) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        live = store.live()
        snapshot = store.latest_snapshot()
        sync = None
        if status is not None:
            sync = {"last_success": views.age(time.time() - status.last_success) if status.last_success else "never",
                    "errors": status.errors_total, "flags": status.flags, "last_error": status.last_error,
                    "failing": status.failing, "changes": status.changes_total,
                    "last_failure": views.age(time.time() - status.last_failure) if status.last_failure else ""}
        from aml_access_console.subjects import role_entries
        return render(request, "overview.html", user, live=live, snapshot=snapshot, sync=sync,
                      role_entries=role_entries(live.content) if live else 0)

    @app.get("/ui/users", response_class=HTMLResponse)
    def users(request: Request) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        snapshot = store.latest_snapshot()
        maps = (snapshot.directory if snapshot else None) or {"users": {}, "groups": {}}
        # The Keycloak users and groups the policies name (doc 14 s16.7): every group with its members, every user with
        # their e-mail and groups.
        groups = [{"name": g, "members": members} for g, members in sorted(maps["groups"].items())]
        people = [{"name": u, "email": e, "groups": sorted(g for g, ms in maps["groups"].items() if u in ms)}
                  for u, e in sorted(maps["users"].items())]
        return render(request, "users.html", user, groups=groups, people=people, snapshot=snapshot,
                      flags=status.flags if status else [], left_out=status.left_out if status else [],
                      sync_enabled=status is not None)

    @app.post("/ui/sync")
    def sync_now(request: Request, csrf: str = Form("")) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        if user["role"] != "admin" or not hmac.compare_digest(csrf, user.get("csrf", "")) or status is None:
            return TEMPLATES.TemplateResponse(request, "denied.html", {"user": user}, status_code=403)
        status.wake.set()
        return RedirectResponse("/ui/users?synced=1", status_code=303)

    @app.get("/ui/history", response_class=HTMLResponse)
    def history(request: Request, a: int = 0, b: int = 0, applied: int = 0) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        versions = store.list_versions(50)
        diff = None
        if a and b:
            old, new = store.get_version(a), store.get_version(b)
            if old and new:
                diff = {"a": a, "b": b, **views.diff_versions(old.content, new.content)}
        return render(request, "history.html", user, versions=versions, events=store.list_events(100), diff=diff,
                      applied=applied)

    @app.get("/ui/resources", response_class=HTMLResponse)
    def resources_page(request: Request, catalog: str = "", schema: str = "", table: str = "", q: str = "",
                       refresh: bool = False) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        live = store.live()
        data = live.content.bundle_data() if live else {"roles": {}, "grants": [], "location_grants": [], "denies": []}
        fixed = uc_tree.read_fixed_denies(settings.policy_dir) if settings.policy_dir else []
        tree = settings.tree.get({**data, "fixed_denies": fixed}, refresh=refresh)
        node, level = None, ""
        if catalog:
            level = "table" if table else "schema" if schema else "catalog"
            node = tree.find(catalog, schema, table) or {"name": table or schema or catalog, "missing": True}
        detail = None
        if node is not None and live is not None:
            snapshot = store.latest_snapshot()
            members: dict[str, list[str]] = {}   # step C: no role labels, OPA reads none
            maps = (snapshot.directory if snapshot else None) or {"users": {}, "groups": {}}
            served = live.content.bundle_data(members, maps["users"], maps["groups"])   # what OPA has now
            detail = {"level": level, "node": node,
                      "effective": uc_tree.effective(settings.matrix, served, members, maps, level, catalog, schema, table),
                      "covering": uc_tree.covering(data, fixed, catalog, schema, table)}
            # The console's policies that name this node, to edit them (the fixed denies of Git are not among them).
            seen = {}
            for entry in [*detail["covering"]["grants"], *[d for d in detail["covering"]["denies"] if not d["fixed"]]]:
                key = policy_key("catalog", entry["catalogs"], entry["schema"], entry.get("tables"), entry.get("columns"))
                seen.setdefault(key, {"key": key, "catalogs": sorted(entry["catalogs"]), "schema": entry["schema"],
                                      "tables": entry.get("tables"), "columns": entry.get("columns")})
            detail["policies"] = list(seen.values())
        return render(request, "resources.html", user, tree=tree, catalogs=uc_tree.filter_tree(tree.catalogs, q), q=q,
                      chosen={"catalog": catalog, "schema": schema, "table": table}, detail=detail,
                      age=views.age(time.time() - tree.fetched_at))

    @app.get("/ui/check", response_class=HTMLResponse)
    def check(request: Request, principal: str = "", privilege: str = "SELECT", catalog: str = "", schema: str = "",
              table: str = "", location: str = "", metastore: bool = False) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        answer, problem = None, ""
        if principal:
            try:
                answer = settings.ask_opa(principal, privilege, views.resource(catalog, schema, table, location, metastore))
                if answer is None:
                    problem = "OPA did not answer."
            except ValueError as error:
                problem = str(error)
        asked = {"principal": principal, "privilege": privilege, "catalog": catalog, "schema": schema, "table": table,
                 "location": location, "metastore": metastore}
        return render(request, "check.html", user, asked=asked, answer=answer, problem=problem, privileges=PRIVILEGES)

    metrics.editor = mount_editor(app, store, cache, settings, render, signed_in)
    mount_policies(app, store, settings, render, signed_in)
    mount_audit(app, store, render, signed_in, PRIVILEGES)
    mount_review(app, store, settings, render, signed_in)
    mount_models(app, settings, render, signed_in)
