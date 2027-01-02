"""What the pages show, computed without I/O (the routes in ui.py only fetch and render)."""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta

from aml_access_console.policy import PolicyContent, canonical_json, who

ADMIN_GROUP, AUDITOR_GROUP, MLRO_GROUP, VALIDATOR_GROUP = "grp_admin", "grp_auditor", "grp_mlro", "grp_validator"


def console_role(groups: list[str]) -> str | None:
    """doc 14 s10: grp_admin edits (and presses Sync now), grp_auditor reads, grp_mlro sees and signs the access review only
    (phase 4b), grp_validator the approval of models only (doc 07), anyone else gets nothing."""
    names = {g.lstrip("/") for g in groups or []}
    if ADMIN_GROUP in names:
        return "admin"
    if AUDITOR_GROUP in names:
        return "auditor"
    if MLRO_GROUP in names:
        return "mlro"
    if VALIDATOR_GROUP in names:
        return "validator"
    return None


def _grant_key(grant: dict) -> tuple:
    return (who(grant), tuple(grant.get("catalogs", grant.get("locations", []))), grant.get("schema", ""),
            tuple(sorted(grant.get("tables") or [])), tuple(sorted(grant.get("columns") or [])),
            tuple(grant["privileges"]), grant.get("valid_from") or "", grant.get("valid_until") or "")


def filter_grants(content: PolicyContent, role: str = "", catalog: str = "", privilege: str = "") -> list[dict]:
    rows = []
    for grant in content.to_data()["grants"]:
        if role and role not in (grant.get("role"), *grant.get("users", []), *grant.get("groups", [])):
            continue
        if catalog and catalog not in grant["catalogs"] and "*" not in grant["catalogs"]:
            continue
        if privilege and privilege not in grant["privileges"]:
            continue
        rows.append(grant)
    return sorted(rows, key=lambda g: (who(g), g["catalogs"], g["schema"]))


def diff_versions(old: PolicyContent, new: PolicyContent) -> dict:
    """Grants and location grants added or removed, members added or removed per role, role sources that changed."""
    def grants(content, key):
        return {_grant_key(g): g for g in content.to_data()[key]}

    result = {}
    old_denies = {d["name"]: d for d in old.to_data().get("denies", [])}
    new_denies = {d["name"]: d for d in new.to_data().get("denies", [])}
    result["denies"] = {"added": [new_denies[n] for n in sorted(set(new_denies) - set(old_denies))],
                        "removed": [old_denies[n] for n in sorted(set(old_denies) - set(new_denies))],
                        "changed": [new_denies[n] for n in sorted(set(old_denies) & set(new_denies))
                                    if old_denies[n] != new_denies[n]]}
    for key in ("grants", "location_grants"):
        a, b = grants(old, key), grants(new, key)
        result[key] = {"added": [b[k] for k in sorted(set(b) - set(a))], "removed": [a[k] for k in sorted(set(a) - set(b))]}
    members = {}
    for role in sorted(set(old.roles) | set(new.roles)):
        before, after = set(old.roles.get(role, [])), set(new.roles.get(role, []))
        if before != after:
            members[role] = {"added": sorted(after - before), "removed": sorted(before - after)}
    result["members"] = members
    sources_old = {r: s.model_dump(exclude_none=True) for r, s in (old.role_sources or {}).items()}
    sources_new = {r: s.model_dump(exclude_none=True) for r, s in (new.role_sources or {}).items()}
    result["role_sources"] = {r: {"before": sources_old.get(r), "after": sources_new.get(r)}
                              for r in sorted(set(sources_old) | set(sources_new)) if sources_old.get(r) != sources_new.get(r)}
    return result


def resource(catalog: str = "", schema: str = "", table: str = "", location: str = "", metastore: bool = False) -> dict:
    """The resource of a question, as Unity Catalog sends it to OPA (as deploy/helm/opa/tests/golden_test.rego builds it)."""
    if metastore:
        return {"id": "m", "type": "METASTORE", "name": "metastore", "parents": []}
    if location:
        return {"id": "e", "type": "EXTERNAL_LOCATION", "name": location, "parents": []}
    if not catalog:
        raise ValueError("name a catalog, an external location or the metastore")
    parent = {"id": "c", "type": "CATALOG", "name": catalog}
    if table and schema:
        return {"id": "t", "type": "TABLE", "name": table,
                "parents": [{"id": "s", "type": "SCHEMA", "name": schema}, parent]}
    if schema:
        return {"id": "s", "type": "SCHEMA", "name": schema, "parents": [parent]}
    return {**parent, "parents": []}


def age(seconds_ago: float | None) -> str:
    if seconds_ago is None:
        return "never"
    if seconds_ago < 90:
        return f"{seconds_ago:.0f} s ago"
    if seconds_ago < 5400:
        return f"{seconds_ago / 60:.0f} min ago"
    return f"{seconds_ago / 3600:.1f} h ago"


def entry_id(entry: dict) -> str:
    """Names one grant, location grant or deny in a form: the hash of its content, so a stale page never removes another."""
    return hashlib.sha256(canonical_json(entry)).hexdigest()[:12]


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def ending(content: PolicyContent, now: datetime, days: int = 7) -> dict[str, list[dict]]:
    """Dated grants (doc 14 s16.2): those that end within `days`, and those already ended (OPA ignores them; tidy them up)."""
    soon, ended = [], []
    for kind in ("grants", "location_grants"):
        for entry in content.to_data()[kind]:
            if not entry.get("valid_until"):
                continue
            until = _instant(entry["valid_until"])
            row = {**entry, "kind": kind}
            if until <= now:
                ended.append(row)
            elif until <= now + timedelta(days=days):
                soon.append(row)
    return {"soon": sorted(soon, key=lambda r: _instant(r["valid_until"])),
            "ended": sorted(ended, key=lambda r: _instant(r["valid_until"]))}
