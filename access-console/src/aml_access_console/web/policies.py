"""The policy screens (doc 14 s9, phase 3d): the grants and denies shown and edited as Ranger shows policies.

A *policy* is a resource and what applies to it: the catalogs and the schema of the grants and denies that name exactly those,
with Allow rows (a grant: role → privileges, dates) and Deny rows (a deny: roles, except roles, privileges). A *location
policy* is the same for the location grants (buckets), with Allow rows only. The data underneath stays grants and denies:
saving a policy replaces, in the admin's draft, the entries of that resource by those of the form, and the draft then goes
through the checks of web/checks.py and Apply (web/editor.py) as before.

GET  /ui/policies                        the policies of the draft (admins who have one) or of the live version
GET  /ui/policies/edit?kind=&key=        the form of one policy (no key: a new one)
POST /ui/policies/save                   action = save | delete | more (one more empty row of each kind); CSRF; admin
"""

from __future__ import annotations

import hashlib
import hmac
import re
from datetime import datetime, timezone

from fastapi import FastAPI, Form, Request
from fastapi.responses import RedirectResponse, Response
from starlette.concurrency import run_in_threadpool

from aml_access_console import subjects
from aml_access_console.policy import PolicyContent, PolicyError, canonical_json, parse
from aml_access_console.web import views
from aml_access_console.web.checks import membership_roles
from aml_access_console.web.editor import _plain, _when

KINDS = ("catalog", "location")
# The permissions each kind of policy offers, as Ranger offers those of a service: what uc.rego reads at that level
# (USE_CATALOG and USE_SCHEMA follow from any of these; OWNER, MANAGE and creating catalogs are the bootstrap admin's).
# A privilege already written in a row is offered too, so that no row loses one by being shown.
PERMISSIONS = {"catalog": ["SELECT", "MODIFY", "BROWSE", "READ_METADATA", "CREATE_TABLE"],
               "location": ["CREATE_EXTERNAL_TABLE"]}
EMPTY_ROWS = 2   # empty Allow and Deny rows under the filled ones; "more" adds one
MAX_ROWS = 20
_SLUG = re.compile(r"[^a-z0-9]+")


def policy_key(kind: str, places: list[str], schema: str = "", tables: list[str] | None = None,
               columns: list[str] | None = None) -> str:
    """One policy per resource: catalogs, schema, and the tables and columns below it when it names some (doc 14 s16.8)."""
    parts = [kind, sorted(places), schema] + ([sorted(tables or []), sorted(columns or [])] if tables or columns else [])
    return hashlib.sha256(canonical_json(parts)).hexdigest()[:12]


def catalog_policies(content: PolicyContent) -> list[dict]:
    """One policy per resource (catalogs, schema, tables, columns): its grants as Allow rows and its denies as Deny rows."""
    data = content.to_data()
    groups: dict[str, dict] = {}

    def group(entry: dict) -> dict:
        catalogs, schema = sorted(entry["catalogs"]), entry["schema"]
        tables, columns = entry.get("tables"), entry.get("columns")
        key = policy_key("catalog", catalogs, schema, tables, columns)
        return groups.setdefault(key, {"kind": "catalog", "key": key, "catalogs": catalogs, "schema": schema,
                                       "tables": sorted(tables) if tables else None,
                                       "columns": sorted(columns) if columns else None, "allows": [], "denies": []})

    for grant in data["grants"]:
        group(grant)["allows"].append(grant)
    for deny in data.get("denies", []):
        group(deny)["denies"].append(deny)
    return sorted(groups.values(), key=lambda p: (p["catalogs"][0] if p["catalogs"] else "", p["catalogs"], p["schema"],
                                                  p["tables"] or [], p["columns"] or []))


def location_policies(content: PolicyContent) -> list[dict]:
    groups: dict[str, dict] = {}
    for grant in content.to_data()["location_grants"]:
        locations = sorted(grant["locations"])
        key = policy_key("location", locations)
        groups.setdefault(key, {"kind": "location", "key": key, "locations": locations, "allows": [], "denies": []})
        groups[key]["allows"].append(grant)
    return sorted(groups.values(), key=lambda p: p["locations"])


def find(content: PolicyContent, kind: str, key: str) -> dict | None:
    policies = catalog_policies(content) if kind == "catalog" else location_policies(content)
    return next((p for p in policies if p["key"] == key), None)


def matches(policy: dict, text: str) -> bool:
    """The finder of the list: a catalog, schema, bucket, role or privilege, any case."""
    text = text.strip().lower()
    if not text:
        return True
    words = [*policy.get("catalogs", []), policy.get("schema", ""), *policy.get("locations", []),
             *(policy.get("tables") or []), *(policy.get("columns") or [])]
    for row in [*policy["allows"], *policy["denies"]]:
        words += [row.get("role", ""), row.get("name", ""), *row.get("roles", []), *row.get("privileges", []),
                  *row.get("users", []), *row.get("groups", [])]
    return any(text in w.lower() for w in words if w)


def _deny_name(policy: dict, index: int, taken: set[str]) -> str:
    base = _SLUG.sub("-", f"deny-{'-'.join(policy['catalogs'])}-{policy['schema']}".lower()).strip("-")[:60]
    name, n = base, index + 1
    while name in taken:
        name, n = f"{base}-{n}", n + 1
    return name


def rows_from_form(form, prefix: str) -> list[dict]:
    """The rows of one kind (allow-0-role, allow-0-privileges, ...), in order; a row without a role (or roles) is skipped."""
    indexes = sorted({int(m.group(1)) for k in form.keys() if (m := re.match(rf"{prefix}-(\d+)-", k))})[:MAX_ROWS * 2]
    rows = []
    for i in indexes:
        get = lambda name: str(form.get(f"{prefix}-{i}-{name}", "")).strip()  # noqa: E731
        many = lambda name: [v for v in form.getlist(f"{prefix}-{i}-{name}") if v]  # noqa: E731
        row = {"role": get("role"), "privileges": many("privileges"), "valid_from": get("valid_from"),
               "valid_until": get("valid_until"), "name": get("name"), "why": get("why"), "roles": many("roles"),
               "except_roles": many("except_roles"), "users": many("users"), "groups": many("groups"),
               "except_users": many("except_users"), "except_groups": many("except_groups")}
        # A row names someone (a role, users or groups) or it is left out: that is how a row is removed.
        if (prefix == "allow" and (row["role"] or row["users"] or row["groups"])) or \
                (prefix == "deny" and (row["roles"] or row["users"] or row["groups"])):
            rows.append(row)
        elif row["privileges"] or row["except_users"] or row["except_groups"] or row["except_roles"]:
            rows.append({**row, "incomplete": True})   # filled in part: say so rather than drop it
    return rows


def policy_from_form(form) -> dict:
    kind = str(form.get("kind", "catalog"))
    kind = kind if kind in KINDS else "catalog"
    policy = {"kind": kind, "key": str(form.get("key", "")), "allows": rows_from_form(form, "allow"),
              "denies": rows_from_form(form, "deny") if kind == "catalog" else []}
    if kind == "catalog":
        typed = [w for w in re.split(r"[,\s]+", str(form.get("catalogs_typed", ""))) if w]
        policy["catalogs"] = sorted(set(form.getlist("catalogs")) | set(typed))
        policy["schema"] = str(form.get("schema", "")).strip() or "*"
        for level in ("tables", "columns"):   # doc 14 s16.8: none (or "*") is every one
            typed = [w for w in re.split(r"[,\s]+", str(form.get(f"{level}_typed", ""))) if w]
            chosen = sorted(set(form.getlist(level)) | set(typed))
            policy[level] = None if not chosen or chosen == ["*"] else chosen
    else:
        policy["locations"] = sorted({w for w in re.split(r"[,\s]+", str(form.get("locations", ""))) if w})
    return policy


def _place_of(policy: dict) -> dict:
    if policy["kind"] != "catalog":
        return {"locations": policy["locations"]}
    place = {"catalogs": policy["catalogs"], "schema": policy["schema"]}
    for level in ("tables", "columns"):
        if policy.get(level):
            place[level] = policy[level]
    return place


def entries(policy: dict, taken_names: set[str]) -> tuple[list[dict], list[dict]]:
    """The grants (or location grants) and denies that the form of a policy stands for."""
    allows, denies = [], []
    for row in policy["allows"]:
        place = _place_of(policy)
        # All that the row names: a role next to users or groups is refused by the model, never cut here.
        who = {k: row[k] for k in ("role", "users", "groups") if row.get(k)}
        entry = {**who, **place, "privileges": row["privileges"]}
        for field in ("valid_from", "valid_until"):
            value = _when(row.get(field, ""))
            if value:
                entry[field] = value
        allows.append(entry)
    for i, row in enumerate(policy["denies"]):
        name = row["name"] or _deny_name(policy, i, taken_names)
        taken_names.add(name)
        who = {k: row[k] for k in ("roles", "except_roles", "users", "groups", "except_users", "except_groups") if row.get(k)}
        denies.append({"name": name, "why": row["why"], **who, **_place_of(policy),
                       "privileges": ["*"] if "*" in row["privileges"] else row["privileges"]})
    return allows, denies


def replace(content: PolicyContent, policy: dict, delete: bool = False) -> PolicyContent:
    """A new content where the policy `policy["key"]` (if any) is replaced by the form, or removed. Raises PolicyError."""
    data = content.to_data()
    old = find(content, policy["kind"], policy["key"]) if policy["key"] else None
    if policy["key"] and old is None:
        raise PolicyError("this policy is no longer in the draft (the page was stale): open the list again")
    grants_key = "grants" if policy["kind"] == "catalog" else "location_grants"
    old_allows = [canonical_json(e) for e in (old["allows"] if old else [])]
    old_denies = {d["name"] for d in (old["denies"] if old else [])}
    kept_grants = [g for g in data[grants_key] if canonical_json(g) not in old_allows]
    kept_denies = [d for d in data.get("denies", []) if d["name"] not in old_denies]
    if delete:
        return parse({**data, grants_key: kept_grants, "denies": kept_denies})
    if policy["kind"] == "catalog" and not policy["catalogs"]:
        raise PolicyError("choose at least one catalog")
    if policy["kind"] == "location" and not policy["locations"]:
        raise PolicyError("write at least one location (a bucket)")
    if not policy["allows"] and not policy["denies"]:
        raise PolicyError("a policy needs at least one Allow or Deny row (or delete it)")
    if any(row.get("incomplete") for row in policy["allows"] + policy["denies"]):
        raise PolicyError("a row has permissions or exceptions but names no one: choose its groups or users, or clear it")
    allows, denies = entries(policy, {d["name"] for d in kept_denies})
    return parse({**data, grants_key: kept_grants + allows, "denies": kept_denies + denies})


def _deny_reaches(deny: dict, allow: dict) -> bool:
    """Whether a deny names the subjects of an Allow row (a role, or users and groups) and does not except them."""
    everyone = any("*" in deny.get(kind, []) for kind in ("roles", "users", "groups"))
    if allow.get("role"):
        if allow["role"] in deny.get("except_roles", []):
            return False
        return everyone or allow["role"] in deny.get("roles", [])
    # Struck only when the deny reaches every user and group of the row, and excepts none of them.
    users, groups = set(allow.get("users", [])), set(allow.get("groups", []))
    if users & set(deny.get("except_users", [])) or groups & set(deny.get("except_groups", [])):
        return False
    return everyone or (users <= set(deny.get("users", [])) and groups <= set(deny.get("groups", [])))


def overridden(policy: dict, allow: dict, denies: list[dict]) -> dict[str, str]:
    """The privileges of an Allow row that a deny (of the console or fixed in Git) takes back on the whole resource:
    privilege -> the name of the deny. A deny that covers only part of the resource is not counted."""
    taken = {}
    for deny in denies:
        if not _deny_reaches(deny, allow):
            continue
        catalogs_covered = "*" in deny["catalogs"] or set(policy["catalogs"]) <= set(deny["catalogs"])
        schema_covered = deny["schema"] == "*" or deny["schema"] == policy["schema"] != "*"
        # A deny on some tables covers a policy on those tables only (a deny on columns refuses the whole table).
        tables_covered = not deny.get("tables") or bool(policy.get("tables")) and set(policy["tables"]) <= set(deny["tables"])
        if not (catalogs_covered and schema_covered and tables_covered):
            continue
        for privilege in allow["privileges"]:
            if "*" in deny["privileges"] or privilege in deny["privileges"]:
                taken.setdefault(privilege, deny["name"])
    return taken


def change_count(live: PolicyContent, draft: PolicyContent) -> int:
    diff = views.diff_versions(live, draft)
    return sum(len(diff[k]["added"]) + len(diff[k]["removed"]) for k in ("grants", "location_grants")) + \
        sum(len(diff["denies"][k]) for k in ("added", "removed", "changed")) + len(diff["role_sources"])


def mount_policies(app: FastAPI, store, settings, render, signed_in) -> None:
    def names(content: PolicyContent, policy: dict | None = None) -> dict:
        """What the pickers offer: the catalogs and schemas of Unity Catalog (the lookup tree) and of the policy."""
        data = content.bundle_data()
        tree = settings.tree.get({**data, "fixed_denies": []})
        catalogs = {c["name"] for c in tree.catalogs} | {c for g in data["grants"] for c in g["catalogs"]}
        schemas = {s["name"] for c in tree.catalogs for s in c["schemas"]} | {g["schema"] for g in data["grants"]}
        buckets = {b for g in data["location_grants"] for b in g["locations"]}
        kind = (policy or {}).get("kind", "catalog")
        rows = [*(policy or {}).get("allows", []), *(policy or {}).get("denies", [])]
        written = {p for row in rows for p in row.get("privileges", []) if p != "*"}
        offered = PERMISSIONS[kind] + sorted(written - set(PERMISSIONS[kind]))
        # The tables of the chosen catalogs and schema, and the columns of the chosen tables, from Unity Catalog's tree
        # (doc 14 s16.8): the form lists them once the schema is chosen (press "+ More rows" to refresh the lists).
        chosen = set((policy or {}).get("catalogs") or [])
        schema = (policy or {}).get("schema") or "*"
        tables = [t for c in tree.catalogs if c["name"] in chosen or "*" in chosen for sch in c["schemas"]
                  if schema in ("*", sch["name"]) for t in sch["tables"]]
        picked = set((policy or {}).get("tables") or [])
        columns = sorted({col["name"] for t in tables if t["name"] in picked for col in t.get("columns", [])})
        snapshot = store.latest_snapshot()
        maps = (snapshot.directory if snapshot else None) or {"users": {}, "groups": {}}
        return {"catalogs": sorted(catalogs - {"*"}), "schemas": sorted(schemas - {"*"}), "buckets": sorted(buckets),
                "roles": sorted(content.roles), "privileges": offered,
                "tables": sorted({t["name"] for t in tables}), "columns": columns,
                "users": sorted(maps["users"]), "groups": sorted(maps["groups"]),
                # The older role form is offered only to a policy that still has a row with a role.
                "with_roles": any(row.get("role") or row.get("roles") or row.get("except_roles") for row in rows)}

    def working(user: dict):
        """The content an admin works on (their draft, or the live version) and whether it is a draft."""
        live = store.live()
        draft = store.get_draft(user["email"]) if user["role"] == "admin" and user.get("email") else None
        return live, draft, (draft.content if draft else live.content if live else None)

    @app.get("/ui/policies")
    def list_page(request: Request, q: str = "", tab: str = "catalog", problem: str = "") -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        tab = tab if tab in KINDS else "catalog"
        live, draft, content = working(user)
        policies = [] if content is None else \
            (catalog_policies(content) if tab == "catalog" else location_policies(content))
        unchanged = set()
        if draft and live:  # mark what the draft changed, as Ranger marks what is not saved yet
            unchanged = {canonical_json(p) for p in catalog_policies(live.content) + location_policies(live.content)}
        shown = [{**p, "changed": bool(draft) and canonical_json(p) not in unchanged} for p in policies if matches(p, q)]
        if tab == "catalog" and content is not None:  # what a deny takes back, fixed denies of Git included
            from aml_access_console.web.resources import read_fixed_denies
            denies = [*content.to_data().get("denies", []),
                      *(read_fixed_denies(settings.policy_dir) if settings.policy_dir else [])]
            for p in shown:
                p["overridden"] = [overridden(p, a, denies) for a in p["allows"]]
        # Fixed codes only: a link cannot put its own words in the red flag; the move's reason comes from the session.
        problem = {"draft": "Apply or discard your draft first: the move to users and groups starts from the live version.",
                   "nothing": "The live version names no role: there is nothing to move.",
                   "move": request.session.pop("move_problem", "")}.get(problem, "")
        movable = bool(live) and subjects.names_roles(live.content)
        return render(request, "policies.html", user, live=live, draft=draft, policies=shown, q=q, tab=tab,
                      problem=problem, movable=movable,
                      total=len(policies), ending=views.ending(content, datetime.now(timezone.utc)) if content else None)

    @app.get("/ui/policies/edit")
    def edit_page(request: Request, kind: str = "catalog", key: str = "", catalog: str = "", schema: str = "",
                  table: str = "") -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        if user["role"] != "admin" or not user.get("email"):
            return render(request, "denied.html", user, status_code=403)
        live, draft, content = working(user)
        if content is None or kind not in KINDS:
            return RedirectResponse("/ui/policies", status_code=303)
        policy = find(content, kind, key) if key else None
        if key and policy is None:
            return render(request, "policy_edit.html", user, policy=None, names=names(content), extra=0, problem=(
                "This policy is no longer there (the draft changed): open the list again."), status_code=404)
        if policy is None:  # a new one, maybe started from the Resources page
            policy = {"kind": kind, "key": "", "catalogs": [catalog] if catalog else [], "schema": schema or "*",
                      "tables": [table] if table else None, "columns": None, "locations": [], "allows": [], "denies": []}
        return render(request, "policy_edit.html", user, policy=policy, names=names(content, policy), problem="",
                      extra=EMPTY_ROWS)

    @app.post("/ui/policies/convert")
    def convert(request: Request, csrf: str = Form("")) -> Response:
        """Move the live version from roles to Keycloak users and groups (doc 14 s16.7, B2b), as a draft: it then goes
        through the checks and Apply like any change."""
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        if user["role"] != "admin" or not user.get("email") or not hmac.compare_digest(csrf, user.get("csrf", "")):
            return render(request, "denied.html", user, status_code=403)
        live = store.live()
        if live is None:
            return RedirectResponse("/ui/policies", status_code=303)
        if store.get_draft(user["email"]) is not None:
            return RedirectResponse("/ui/policies?problem=draft", status_code=303)
        if not subjects.names_roles(live.content):
            return RedirectResponse("/ui/policies?problem=nothing", status_code=303)
        snapshot = store.latest_snapshot()
        maps = (snapshot.directory if snapshot else None) or {"users": {}, "groups": {}}
        members = membership_roles(live.content, snapshot.membership if snapshot and live.content.role_sources else {})
        try:
            moved = subjects.to_users_and_groups(live.content, members, maps)
        except PolicyError as error:
            request.session["move_problem"] = _plain(str(error))[:500]
            return RedirectResponse("/ui/policies?problem=move", status_code=303)
        store.save_draft(user["email"], live.version, moved)
        return RedirectResponse("/ui/draft", status_code=303)

    @app.post("/ui/policies/save")
    async def save(request: Request) -> Response:
        form = await request.form()  # only reading the form is async: the rest reads Postgres, in the thread pool
        return await run_in_threadpool(save_form, request, form)

    def save_form(request: Request, form) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        if user["role"] != "admin" or not user.get("email") or \
                not hmac.compare_digest(str(form.get("csrf", "")), user.get("csrf", "")):
            return render(request, "denied.html", user, status_code=403)
        live, draft, content = working(user)
        if content is None:
            return RedirectResponse("/ui/policies", status_code=303)
        policy = policy_from_form(form)
        action = str(form.get("action", "save"))
        if action == "more":  # one more empty row of each kind, keeping what was typed
            try:
                extra = int(str(form.get("extra", EMPTY_ROWS))) + 1
            except ValueError:
                extra = EMPTY_ROWS
            return render(request, "policy_edit.html", user, policy=policy, names=names(content, policy), problem="",
                          extra=min(extra, MAX_ROWS))
        try:
            changed = replace(content, policy, delete=action == "delete")
        except PolicyError as error:
            return render(request, "policy_edit.html", user, policy=policy, names=names(content, policy),
                          problem=_plain(str(error)), extra=EMPTY_ROWS, status_code=400)
        store.save_draft(user["email"], draft.based_on if draft else live.version, changed)
        return RedirectResponse(f"/ui/policies?tab={policy['kind']}&saved=1", status_code=303)
