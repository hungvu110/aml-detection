"""The access review (doc 14 s16.5, phase 4b): who can read the classified data, and the MLRO's quarterly sign-off.

GET  /ui/review          the report, as of now: for C3, C4 and C5 (classification.json, from doc 06 s3 and s2.3), each table,
                         who may SELECT it (asked of the real Rego, as the Resources page asks), through which grant, from
                         which Keycloak group or client, and their members now. Admins, auditors and the MLRO.
GET  /ui/review.csv      the same, one line per member, for the audit file.
POST /ui/review/sign     the MLRO signs the report shown (bound to its hash): a `review` event, append-only like the others,
                         that keeps the rows signed.

Who may read is asked for each role alone, and for each set of roles that a real person holds (their rights add up, and a
deny may except one of them). Who signs: a member of grp_mlro who is not in grp_admin (the people who change the rights do not
certify them). grp_mlro sees only these pages (web/ui.py). The tables come from Unity Catalog's tree (read as the lookup
identity). When it cannot be read, "every table" of an entry is asked as one probe, which can miss a reader whose grant names
one schema: the report is shown, marked incomplete, and cannot be signed.
"""

from __future__ import annotations

import csv
import hashlib
import hmac
import io
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response

from aml_access_console.policy import names_users_or_groups
from aml_access_console.web.checks import membership_roles
from aml_access_console.web.opa_run import OpaUnavailable, evaluate
from aml_access_console.web.resources import ANY_TABLE, covering, node_resource, read_fixed_denies

log = logging.getLogger("aml_access_console")
CLASSIFICATION = Path(__file__).resolve().parents[1] / "classification.json"
ANY_SCHEMA = "<any schema>"
MLRO_GROUP = "grp_mlro"
REVIEW_REGO = """package aml.review

import rego.v1

import data.aml.uc

# For each asked table (by its index): the principals of data.review.principals that may SELECT it.
readers[i] := {p |
	some p in data.review.principals
	uc.decision.allow with input as {"principal": {"id": "r", "email": p}, "privilege": "SELECT", "resource": q}
} if some i, q in data.review.tables
"""


def load_classification(path: Path = CLASSIFICATION) -> dict:
    data = json.loads(path.read_text())
    for entry in data["entries"]:
        if entry["level"] not in data["levels"] or not entry["catalogs"] or not entry["schema"] or not entry["table"]:
            raise ValueError(f"bad classification entry: {entry}")
    return data


@dataclass(frozen=True)
class Classified:
    level: str
    catalog: str
    schema: str
    table: str
    columns: tuple[str, ...]
    exact: bool = True          # False: "every table" probed as one, Unity Catalog's tree could not be read

    @property
    def name(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table}"


@dataclass
class Reader:
    role: str                   # one role, or "auditor + svc-eval" when only that set of roles reads
    source: str                 # "group grp_analyst", "client svc-detect", "members written in the policy", ...
    members: list[str]
    grants: list[str]           # the grants active now that give SELECT here, in words


@dataclass
class Report:
    rows: list[tuple[Classified, list[Reader], list[str]]]     # (table, readers now, grants that start later)
    levels: dict[str, str]
    outside: list[str]
    live_version: int
    snapshot: int | None
    tree_source: str
    bootstrap_admin: str = ""
    error: str = ""
    generated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def complete(self) -> bool:
        """Every table was named by Unity Catalog's tree: no probe stands in for them (a probe can miss a reader)."""
        return not self.error and all(item.exact for item, _, _ in self.rows)

    def summary(self) -> dict[str, dict]:
        out = {}
        for level in self.levels:
            rows = [(item, readers) for item, readers, _ in self.rows if item.level == level]
            roles = sorted({r.role for _, readers in rows for r in readers})
            people = sorted({m for _, readers in rows for r in readers for m in r.members})
            out[level] = {"tables": len(rows), "roles": roles, "people": people}
        return out

    def signed_rows(self) -> list:
        """The rows as they are signed and kept in the review event."""
        return [[item.level, item.name, list(item.columns), item.exact,
                 [[r.role, r.source, r.members, r.grants] for r in readers], upcoming]
                for item, readers, upcoming in self.rows]

    @property
    def sha256(self) -> str:
        """What the MLRO signs: everything the report shows, except the time it was computed."""
        body = {"version": self.live_version, "snapshot": self.snapshot, "error": self.error, "tree": self.tree_source,
                "bootstrap_admin": self.bootstrap_admin, "rows": self.signed_rows()}
        return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()

    def csv(self) -> str:
        out = io.StringIO()
        writer = csv.writer(out)
        sha, at = self.sha256, self.generated_at.isoformat()
        writer.writerow(["level", "table", "columns", "role", "keycloak_source", "member", "through", "starts_later",
                         "exact", "live_version", "identity_snapshot", "report_sha256", "generated_at"])

        def line(*values) -> None:
            writer.writerow([_cell(v) for v in (*values, self.live_version, self.snapshot or "", sha, at)])

        for item, readers, upcoming in self.rows:
            exact = "yes" if item.exact else "no (probe)"
            columns = " ".join(item.columns) or "(whole table)"
            for reader in readers:
                for member in reader.members or [""]:
                    line(item.level, item.name, columns, reader.role, reader.source, member, "; ".join(reader.grants),
                         "; ".join(upcoming), exact)
            if not readers:
                line(item.level, item.name, columns, "(nobody)", "", "", "", "; ".join(upcoming), exact)
        if self.bootstrap_admin:
            line("all", "*", "", "bootstrap_admin", "break-glass admin in Git", self.bootstrap_admin, "uc.rego", "", "yes")
        return out.getvalue()


def _cell(value) -> str:
    """A spreadsheet must not run a cell as a formula (CSV injection)."""
    text = str(value)
    return f"'{text}" if text[:1] in ("=", "+", "-", "@", "\t", "\r") else text


def expand(classification: dict, tree) -> list[Classified]:
    """The tables of each entry: "*" is filled from Unity Catalog's tree; without it, one probe stands for them."""
    known = tree is not None and getattr(tree, "source", "") == "unity-catalog"
    items: list[Classified] = []
    for entry in classification["entries"]:
        columns = tuple(entry.get("columns") or ())
        for catalog in entry["catalogs"]:
            node = tree.find(catalog) if known else None
            schemas = [entry["schema"]] if entry["schema"] != "*" else \
                ([s["name"] for s in node["schemas"]] if node else []) or [ANY_SCHEMA]
            for schema in schemas:
                if entry["table"] != "*":
                    items.append(Classified(entry["level"], catalog, schema, entry["table"], columns,
                                            exact=schema != ANY_SCHEMA))
                    continue
                found = tree.find(catalog, schema) if known and schema != ANY_SCHEMA else None
                tables = [t["name"] for t in found["tables"]] if found else []
                items += [Classified(entry["level"], catalog, schema, t, columns) for t in tables] or \
                    [Classified(entry["level"], catalog, schema, ANY_TABLE, columns, exact=False)]
    return items


def principals(roles: list[str], members: dict[str, list[str]]) -> dict[str, tuple[str, ...]]:
    """The principals to ask: one per role alone, and one per set of two or more roles that a real person holds."""
    asked = {f"{role}@review.invalid": (role,) for role in roles}
    held: dict[str, set[str]] = {}
    for role, people in members.items():
        for person in people:
            held.setdefault(person, set()).add(role)
    for n, combo in enumerate(sorted({tuple(sorted(r)) for r in held.values() if len(r) > 1})):
        asked[f"combo-{n}@review.invalid"] = combo
    return asked


class OpaReview:
    """Who may SELECT each table, asked of the real Rego (uc.rego and bootstrap.json of the ConfigMap opa-policy):
    returns, for each table, the role sets (of `asked`) whose principal may read it."""

    def __init__(self, opa: str, rego_dir: Path, timeout: float = 15) -> None:
        self.opa, self.rego_dir, self.timeout = opa, rego_dir, timeout

    def __call__(self, bundle_data: dict, items: list[Classified], asked: dict[str, tuple[str, ...]]) -> list[set[tuple]]:
        roles: dict[str, list[str]] = {role: [] for role in bundle_data["roles"]}
        for principal, combo in asked.items():
            for role in combo:
                roles.setdefault(role, []).append(principal)
        data = {**bundle_data, "roles": roles}
        tables = [node_resource(i.catalog, i.schema, i.table) for i in items]
        files = {"uc.rego": self.rego_dir / "uc.rego", "bootstrap.json": self.rego_dir / "bootstrap.json",
                 "review.rego": REVIEW_REGO, "data.json": json.dumps(data),
                 "tables.json": json.dumps({"review": {"tables": tables, "principals": sorted(asked)}})}
        answer = evaluate(self.opa, files, "data.aml.review.readers", self.timeout) or {}
        return [{asked[p] for p in answer.get(str(i), answer.get(i, []))} for i in range(len(items))]


def _source(content, role: str) -> str:
    source = (content.role_sources or {}).get(role)
    if source is None:
        return "members written in the policy"
    return f"group {source.group}" if source.group else f"client {source.client}"


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _grant_words(g: dict) -> str:
    dates = (f" from {g['valid_from']}" if g.get("valid_from") else "") + \
        (f" until {g['valid_until']}" if g.get("valid_until") else "")
    return f"{g['role']}: SELECT on {', '.join(g['catalogs'])} · {g['schema']}{dates}"


def _selecting(data: dict, item: Classified) -> list[dict]:
    schema = "" if item.schema == ANY_SCHEMA else item.schema
    return [g for g in covering(data, [], item.catalog, schema)["grants"] if "SELECT" in g["privileges"]]


def _through(grants: list[dict], roles: tuple[str, ...], now: datetime) -> list[str]:
    def active(g: dict) -> bool:
        return (not g.get("valid_from") or _instant(g["valid_from"]) <= now) and \
            (not g.get("valid_until") or now < _instant(g["valid_until"]))

    words = [_grant_words(g) for g in grants if g["role"] in roles and active(g)]
    return [w.split(": ", 1)[1] for w in words] if len(roles) == 1 else words


def build(classification: dict, live, snapshot, tree, asker: Callable | None, bootstrap_admin: str = "",
          now: datetime | None = None) -> Report:
    now = now or datetime.now(timezone.utc)
    data = live.content.bundle_data()
    members = membership_roles(live.content, snapshot.membership if snapshot and live.content.role_sources else {})
    items = expand(classification, tree)
    report = Report([], classification["levels"], classification.get("outside_unity_catalog", []), live.version,
                    snapshot.seq if snapshot and live.content.role_sources else None,
                    getattr(tree, "source", "none"), bootstrap_admin, generated_at=now)
    if asker is None:
        report.error = "the review needs the opa binary, which is not configured"
        return report
    if any(names_users_or_groups(e) for kind in ("grants", "location_grants", "denies") for e in data[kind]):
        # Step B1 of doc 14 s16.7: the readers are asked role by role, so one through a user or group grant would be missed.
        report.error = ("the live version has grants or denies that name Keycloak users or groups, which this review does not"
                        " read yet (doc 14 s16.7, step B2): it cannot be signed")
        return report
    asked = principals(sorted(data["roles"]), members)
    try:
        readers = asker(data, items, asked)
    except OpaUnavailable as error:
        report.error = f"OPA could not be asked: {error}"
        return report
    for item, combos in zip(items, readers):
        grants = _selecting(data, item)
        rows = [Reader(role, _source(live.content, role), members.get(role, []), _through(grants, (role,), now))
                for (role,) in sorted(c for c in combos if len(c) == 1)]
        alone = {r.role for r in rows}
        for combo in sorted(c for c in combos if len(c) > 1 and not set(c) & alone):
            people = sorted(set.intersection(*(set(members.get(role, [])) for role in combo)))
            rows.append(Reader(" + ".join(combo), "people who hold all these roles", people,
                               _through(grants, combo, now)))
        upcoming = [_grant_words(g) for g in grants if g.get("valid_from") and _instant(g["valid_from"]) > now]
        report.rows.append((item, rows, upcoming))
    return report


def quarter(moment: datetime) -> str:
    return f"{moment.year}-Q{(moment.month - 1) // 3 + 1}"


def can_sign(user: dict) -> bool:
    groups = set(user.get("groups", []))
    return MLRO_GROUP in groups and "grp_admin" not in groups and bool(user.get("email"))


def mount_review(app: FastAPI, store, settings, render, signed_in) -> None:
    classification = load_classification()

    def report() -> Report | None:
        live = store.live()
        if live is None:
            return None
        snapshot = store.latest_snapshot() if live.content.role_sources else None
        data = live.content.bundle_data()
        fixed = read_fixed_denies(settings.policy_dir) if settings.policy_dir else []
        tree = settings.tree.get({**data, "fixed_denies": fixed})
        boot = ""
        if settings.policy_dir:
            try:
                boot = json.loads((settings.policy_dir / "bootstrap.json").read_text()).get("bootstrap_admin", "")
            except (OSError, ValueError):
                boot = ""
        return build(classification, live, snapshot, tree, settings.review, boot)

    def page(request: Request, user: dict, problem: str = "", signed: str = "", status_code: int = 200) -> Response:
        current = report()
        reviews = store.list_reviews(20)
        now = datetime.now(timezone.utc)
        last = reviews[0] if reviews else None
        just_signed = next((e for e in reviews if signed and e.detail.get("report_sha256", "").startswith(signed)), None)
        return render(request, "review.html", user, report=current, summary=current.summary() if current else {},
                      reviews=reviews, last=last, due=last is None or last.detail.get("quarter") != quarter(now),
                      quarter=quarter(now), can_sign=can_sign(user), problem=problem, just_signed=just_signed,
                      status_code=status_code)

    @app.get("/ui/review", response_class=HTMLResponse)
    def show(request: Request, signed: str = "") -> Response:
        user = signed_in(request)
        return user if isinstance(user, Response) else page(request, user, signed=signed[:12])

    @app.get("/ui/review.csv")
    def export(request: Request) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        current = report()
        if current is None:
            return Response("no live version\n", status_code=404, media_type="text/plain")
        if current.error:   # a refused report would read as "nobody but the admin reads"
            return Response(f"no review: {current.error}\n", status_code=409, media_type="text/plain")
        name = f"access-review-v{current.live_version}-{current.generated_at:%Y%m%d}.csv"
        return Response(current.csv(), media_type="text/csv",
                        headers={"Content-Disposition": f'attachment; filename="{name}"'})

    @app.post("/ui/review/sign")
    def sign(request: Request, csrf: str = Form(""), report_sha: str = Form(""), note: str = Form("")) -> Response:
        user = signed_in(request)
        if isinstance(user, Response):
            return user
        if not can_sign(user) or not hmac.compare_digest(csrf, user.get("csrf", "")):
            return render(request, "denied.html", user, status_code=403)
        current = report()
        if current is None or not current.complete:
            return page(request, user, "The report is not complete (Unity Catalog's tables could not be read, or OPA "
                                       "could not be asked), so it cannot be signed.", status_code=409)
        if not hmac.compare_digest(report_sha, current.sha256):
            return page(request, user, "The rights changed after this page was shown: read the report again, then sign.",
                        status_code=409)
        summary = {level: {"tables": s["tables"], "roles": s["roles"], "people": len(s["people"])}
                   for level, s in current.summary().items()}
        detail = {"quarter": quarter(datetime.now(timezone.utc)), "report_sha256": current.sha256,
                  "snapshot": current.snapshot, "summary": summary, "note": note.strip()[:500],
                  "bootstrap_admin": current.bootstrap_admin, "rows": current.signed_rows()}
        store.add_review(user["email"], current.live_version, detail)
        log.info("access review signed by %s (v%s, report %s)", user["email"], current.live_version, current.sha256[:12])
        return RedirectResponse(f"/ui/review?signed={current.sha256[:12]}", status_code=303)
