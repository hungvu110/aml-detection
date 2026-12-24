"""What the pages show, computed without I/O (the routes in ui.py only fetch and render)."""

from __future__ import annotations

from aml_access_console.policy import PolicyContent

ADMIN_GROUP, AUDITOR_GROUP = "grp_admin", "grp_auditor"


def console_role(groups: list[str]) -> str | None:
    """doc 14 s10: grp_admin edits (and presses Sync now), grp_auditor reads, anyone else gets nothing."""
    names = {g.lstrip("/") for g in groups or []}
    if ADMIN_GROUP in names:
        return "admin"
    if AUDITOR_GROUP in names:
        return "auditor"
    return None


def _grant_key(grant: dict) -> tuple:
    return (grant["role"], tuple(grant.get("catalogs", grant.get("locations", []))), grant.get("schema", ""),
            tuple(grant["privileges"]), grant.get("valid_from") or "", grant.get("valid_until") or "")


def filter_grants(content: PolicyContent, role: str = "", catalog: str = "", privilege: str = "") -> list[dict]:
    rows = []
    for grant in content.to_data()["grants"]:
        if role and grant["role"] != role:
            continue
        if catalog and catalog not in grant["catalogs"] and "*" not in grant["catalogs"]:
            continue
        if privilege and privilege not in grant["privileges"]:
            continue
        rows.append(grant)
    return sorted(rows, key=lambda g: (g["role"], g["catalogs"], g["schema"]))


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
