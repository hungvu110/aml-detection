"""The Resources page (doc 14 s9, phase 3c): the tree of Unity Catalog and, for each node, who may do what.

The tree is read from Unity Catalog as the console's lookup identity (Ranger's "lookup user"): the service account of the
Keycloak client access-console, whose e-mail access-console@aml.local is a registered UC user, and to which uc.rego gives
BROWSE only (data.console_lookup, in Git). So the console sees every name and reads no row. The tree is kept for TREE_SECONDS;
when Unity Catalog does not answer, the names written in the policy are shown instead, marked as such.

Who may do what is asked of the real Rego with the opa binary (as G1 is): one principal per role, on the node, for the
privileges that matter at that level. The policies that cover the node (grants, the console's denies and the fixed ones of
Git) are listed next to it, as Ranger lists the policies of a resource.
"""

from __future__ import annotations

import json
import logging
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from aml_access_console.web.opa_run import OpaUnavailable, evaluate

log = logging.getLogger("aml_access_console")
TREE_SECONDS = 300
TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange"
ACCESS_TOKEN = "urn:ietf:params:oauth:token-type:access_token"
ANY_TABLE = "<any table>"   # the probe of a schema node: what its tables allow, without naming one

# What each level shows, in that order (the privileges that UC asks at that level).
PRIVILEGES = {
    "catalog": ["USE_CATALOG", "BROWSE"],
    "schema": ["USE_SCHEMA", "BROWSE", "SELECT", "MODIFY", "CREATE_TABLE"],
    "table": ["SELECT", "MODIFY", "READ_METADATA", "BROWSE"],
}


class CatalogUnavailable(Exception):
    """Unity Catalog or Keycloak did not answer as expected (the message never holds a token)."""


@dataclass
class Tree:
    catalogs: list[dict]                 # [{name, comment, schemas: [{name, comment, tables: [{name, type, format}]}]}]
    fetched_at: float
    source: str = "unity-catalog"        # or "policy" when Unity Catalog did not answer
    error: str = ""

    def find(self, catalog: str, schema: str = "", table: str = "") -> dict | None:
        node = next((c for c in self.catalogs if c["name"] == catalog), None)
        if node is None or not schema:
            return node
        node = next((s for s in node["schemas"] if s["name"] == schema), None)
        if node is None or not table:
            return node
        return next((t for t in node["tables"] if t["name"] == table), None)

    @property
    def counts(self) -> dict[str, int]:
        schemas = [s for c in self.catalogs for s in c["schemas"]]
        return {"catalogs": len(self.catalogs), "schemas": len(schemas), "tables": sum(len(s["tables"]) for s in schemas)}


def _call(method: str, url: str, token: str | None = None, form: dict | None = None, timeout: float = 10) -> dict:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    data = None
    if form is not None:
        data, headers["Content-Type"] = urllib.parse.urlencode(form).encode(), "application/x-www-form-urlencoded"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 (in-cluster addresses from values)
            return json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        raise CatalogUnavailable(f"{urllib.parse.urlsplit(url).path} answered {error.code}") from error
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as error:
        raise CatalogUnavailable(f"{urllib.parse.urlsplit(url).netloc} did not answer: {error}") from error


class UnityCatalogReader:
    """Signs in as the lookup identity (client credentials, then UC's token exchange) and lists the names."""

    def __init__(self, uc_url: str, token_url: str, client_id: str, client_secret: str,
                 call: Callable[..., dict] = _call) -> None:
        self.uc, self.token_url, self.client_id, self.secret, self.call = uc_url.rstrip("/"), token_url, client_id, \
            client_secret, call

    def _token(self) -> str:
        identity = self.call("POST", self.token_url, form={"grant_type": "client_credentials", "client_id": self.client_id,
                                                           "client_secret": self.secret})
        answer = self.call("POST", f"{self.uc}/api/1.0/unity-control/auth/tokens", form={
            "grant_type": TOKEN_EXCHANGE, "subject_token": identity["access_token"], "subject_token_type": ACCESS_TOKEN,
            "requested_token_type": ACCESS_TOKEN})
        return answer["access_token"]

    def _list(self, token: str, kind: str, **params) -> list[dict]:
        items, page = [], None
        for _ in range(100):  # a bound, never a loop on a server that keeps giving a token
            query = {**params, "include_browse": "true", "max_results": "1000", **({"page_token": page} if page else {})}
            answer = self.call("GET", f"{self.uc}/api/2.1/unity-catalog/{kind}?{urllib.parse.urlencode(query)}", token)
            items += answer.get(kind) or []
            page = answer.get("next_page_token")
            if not page:
                break
        return items

    def tree(self) -> Tree:
        token = self._token()
        catalogs = []
        for c in sorted(self._list(token, "catalogs"), key=lambda c: c["name"]):
            schemas = []
            for s in sorted(self._list(token, "schemas", catalog_name=c["name"]), key=lambda s: s["name"]):
                tables = [{"name": t["name"], "type": t.get("table_type", ""), "format": t.get("data_source_format", ""),
                           "columns": [{"name": col.get("name", ""), "type": col.get("type_name", "")}
                                       for col in sorted(t.get("columns") or [], key=lambda col: col.get("position", 0))]}
                          for t in self._list(token, "tables", catalog_name=c["name"], schema_name=s["name"])]
                schemas.append({"name": s["name"], "comment": s.get("comment") or "",
                                "tables": sorted(tables, key=lambda t: t["name"])})
            catalogs.append({"name": c["name"], "comment": c.get("comment") or "", "schemas": schemas})
        return Tree(catalogs, time.time())


def tree_from_policy(data: dict) -> list[dict]:
    """The names that the policy writes (grants and denies), when Unity Catalog cannot be read: no table, no comment."""
    names: dict[str, set[str]] = {}
    for entry in [*data.get("grants", []), *data.get("denies", []), *data.get("fixed_denies", [])]:
        for catalog in entry.get("catalogs", []):
            if catalog != "*":
                names.setdefault(catalog, set())
                if entry.get("schema", "*") != "*":
                    names[catalog].add(entry["schema"])
    return [{"name": c, "comment": "", "schemas": [{"name": s, "comment": "", "tables": []} for s in sorted(schemas)]}
            for c, schemas in sorted(names.items())]


class TreeCache:
    """One reader at a time; the last tree is kept TREE_SECONDS, and kept on a failure (shown with its age and the error)."""

    def __init__(self, reader: UnityCatalogReader | None, seconds: float = TREE_SECONDS) -> None:
        self.reader, self.seconds = reader, seconds
        self._lock = threading.Lock()
        self.current: Tree | None = None

    def get(self, policy_data: dict, refresh: bool = False) -> Tree:
        with self._lock:
            fresh = self.current is not None and self.current.source == "unity-catalog" and \
                time.time() - self.current.fetched_at < self.seconds
            if fresh and not refresh:
                return self.current
            if self.reader is None:
                return Tree(tree_from_policy(policy_data), time.time(), "policy", "Unity Catalog is not configured")
            try:
                self.current = self.reader.tree()
            except (CatalogUnavailable, KeyError) as error:
                log.warning("cannot read the tree of Unity Catalog: %s", error)
                if self.current is not None and self.current.source == "unity-catalog":
                    self.current.error = str(error)  # the last good tree, with its age
                    return self.current
                return Tree(tree_from_policy(policy_data), time.time(), "policy", str(error))
            return self.current


def node_resource(catalog: str, schema: str = "", table: str = "") -> dict:
    """The resource as Unity Catalog sends it to OPA; a schema node is probed through ANY_TABLE for SELECT and MODIFY."""
    parent = {"id": "c", "type": "CATALOG", "name": catalog}
    if table:
        return {"id": "t", "type": "TABLE", "name": table,
                "parents": [{"id": "s", "type": "SCHEMA", "name": schema}, parent]}
    if schema:
        return {"id": "s", "type": "SCHEMA", "name": schema, "parents": [parent]}
    return {**parent, "parents": []}


MATRIX_REGO = """package aml.matrix

import rego.v1

import data.aml.uc

# For each person (an e-mail of data.matrix.principals): the privileges they get on each asked resource.
allowed[person] := {question.key: privileges |
	some question in data.matrix.questions
	privileges := {p |
		some p in question.privileges
		uc.decision.allow with input as {"principal": {"id": "m", "email": person}, "privilege": p, "resource": question.resource}
	}
} if some person in data.matrix.principals
"""


def people(members: dict[str, list[str]], maps: dict) -> list[str]:
    """Everyone OPA could be asked about: the e-mails of the Keycloak users and of the members of the roles (doc 14 s16.7).
    As written: uc.rego compares the members of a role with their case, and the maps hold lower case already."""
    return sorted({e for ms in members.values() for e in ms} | set(maps.get("users", {}).values()))


def identify(email: str, members: dict[str, list[str]], maps: dict) -> tuple[str, list[str], list[str], list[str]]:
    """Who an e-mail is: (their username, or the e-mail when Keycloak has no one account for it; that one username, or none;
    its groups; the roles). As in uc.rego, user and group rights go to one account only: two accounts on one e-mail have none."""
    names = sorted(u for u, e in maps.get("users", {}).items() if e == email.lower())
    one = names if len(names) == 1 else []
    groups = sorted(g for g, users in maps.get("groups", {}).items() if set(users) & set(one))
    roles = sorted(r for r, ms in members.items() if email in ms)
    return (one[0] if one else email), one, groups, roles


def via(groups: list[str], roles: list[str]) -> str:
    return " · ".join(filter(None, [f"groups {', '.join(groups)}" if groups else "",
                                    f"roles {', '.join(roles)}" if roles else ""])) or "no group nor role"


@dataclass
class Effective:
    roles: list[dict] = field(default_factory=list)   # one per person: [{role: who, members: [via], email, allowed}]
    privileges: list[str] = field(default_factory=list)
    error: str = ""


class OpaMatrix:
    """Who may do what on one node, asked of the real Rego (uc.rego and bootstrap.json of the ConfigMap opa-policy)."""

    def __init__(self, opa: str, rego_dir: Path, timeout: float = 15) -> None:
        self.opa, self.rego_dir, self.timeout = opa, rego_dir, timeout

    def __call__(self, bundle_data: dict, asked: list[str], level: str, catalog: str, schema: str = "",
                 table: str = "") -> dict[str, set]:
        privileges = PRIVILEGES[level]
        questions = [{"key": "node", "resource": node_resource(catalog, schema, table),
                      "privileges": [p for p in privileges if level != "schema" or p not in ("SELECT", "MODIFY")]}]
        if level == "schema":  # what the tables of the schema allow
            questions.append({"key": "tables", "resource": node_resource(catalog, schema, ANY_TABLE),
                              "privileges": ["SELECT", "MODIFY"]})
        # Each real person with the real data: roles, users and groups add up and the denies apply, as in OPA.
        files = {"uc.rego": self.rego_dir / "uc.rego", "bootstrap.json": self.rego_dir / "bootstrap.json",
                 "matrix.rego": MATRIX_REGO, "data.json": json.dumps(bundle_data),
                 "questions.json": json.dumps({"matrix": {"questions": questions, "principals": sorted(asked)}})}
        answer = evaluate(self.opa, files, "data.aml.matrix.allowed", self.timeout) or {}
        return {person: set(by_key.get("node", [])) | set(by_key.get("tables", [])) for person, by_key in answer.items()}


def effective(matrix: Callable[..., dict[str, set]] | None, bundle_data: dict, members: dict[str, list[str]],
              maps: dict, level: str, catalog: str, schema: str = "", table: str = "") -> Effective:
    result = Effective(privileges=PRIVILEGES[level])
    if matrix is None:
        result.error = "the effective rights need the opa binary, which is not configured"
        return result
    asked = people(members, maps)
    try:
        allowed = matrix(bundle_data, asked, level, catalog, schema, table)
    except OpaUnavailable as error:
        result.error = f"OPA could not be asked: {error}"
        return result
    for email in asked:
        got = allowed.get(email, set())
        name, _, groups, roles = identify(email, members, maps)
        result.roles.append({"role": name, "members": [via(groups, roles)], "email": email,
                             "allowed": {p: p in got for p in result.privileges}})
    # People with a right first, as Ranger lists who has access before who has none.
    result.roles.sort(key=lambda r: (not any(r["allowed"].values()), r["role"]))
    return result


def covering(data: dict, fixed_denies: list[dict], catalog: str, schema: str = "", table: str = "") -> dict[str, list[dict]]:
    """The grants and denies that name this node (a catalog node: every one on that catalog, with its schema; a table node:
    those on every table or on that one, doc 14 s16.8)."""
    def on_node(entry: dict) -> bool:
        if catalog not in entry.get("catalogs", []) and "*" not in entry.get("catalogs", []):
            return False
        if schema and entry.get("schema", "*") not in ("*", schema):
            return False
        tables = entry.get("tables") or ["*"]
        return not table or "*" in tables or table in tables

    return {"grants": [g for g in data.get("grants", []) if on_node(g)],
            "denies": [{**d, "fixed": False} for d in data.get("denies", []) if on_node(d)] +
                      [{**d, "fixed": True} for d in fixed_denies if on_node(d)]}


def read_fixed_denies(rego_dir: Path) -> list[dict]:
    try:
        return json.loads((rego_dir / "bootstrap.json").read_text()).get("fixed_denies", [])
    except (OSError, ValueError):
        return []


def filter_tree(catalogs: list[dict], text: str) -> list[dict]:
    """The nodes whose name holds `text` (any case), with their parents; a matching catalog or schema keeps all below it."""
    text = text.strip().lower()
    if not text:
        return catalogs
    kept = []
    for c in catalogs:
        if text in c["name"].lower():
            kept.append(c)
            continue
        schemas = []
        for s in c["schemas"]:
            if text in s["name"].lower():
                schemas.append(s)
            elif any(text in t["name"].lower() for t in s["tables"]):
                schemas.append({**s, "tables": [t for t in s["tables"] if text in t["name"].lower()]})
        if schemas:
            kept.append({**c, "schemas": schemas})
    return kept
