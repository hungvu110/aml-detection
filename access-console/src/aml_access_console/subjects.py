"""Moving a version from roles to Keycloak users and groups (doc 14 s16.7, step B2b).

Each entry that names a role names instead what the role stands for: the group of its role source (`grp_analyst`), the
service account of its client (`service-account-svc-pipeline`), or the accounts of the members written in the version. A
deny's `"*"` becomes `users: ["*"]`, and its except roles become except groups and except users. The roles and role
sources stay in the version: the fixed denies of Git still name roles until step C. Nothing is moved when a group or
account is missing from Keycloak, since the entry would then reach no one: the admin fixes Keycloak first.
"""

from __future__ import annotations

from aml_access_console.policy import PolicyContent, PolicyError, parse

SERVICE_ACCOUNT = "service-account-{client}"


def role_targets(content: PolicyContent) -> dict[str, set[tuple[str, str]]]:
    """What each role with a source stands for: ("group", grp_x) or ("user", service-account-x) (for the guards)."""
    out = {}
    for role, source in (content.role_sources or {}).items():
        out[role] = {("group", source.group)} if source.group else {("user", SERVICE_ACCOUNT.format(client=source.client))}
    return out


def _check_same_people(role: str, names: list[str], members: dict[str, list[str]], maps: dict) -> None:
    """The move keeps the rights of the same people only if the accounts reach exactly the role's members, each by an
    e-mail no other account has (uc.rego gives a user or group grant to one account only)."""
    users = maps.get("users", {})
    holders: dict[str, int] = {}
    for email in users.values():
        holders[email] = holders.get(email, 0) + 1
    shared = sorted(u for u in names if holders.get(users.get(u, ""), 0) > 1)
    if shared:
        raise PolicyError(f"the role {role} cannot move: {', '.join(shared)} share an e-mail with another account, which "
                          "would lose every right; fix Keycloak first")
    reached = {users[u] for u in names if u in users}
    wanted = {e.lower() for e in members.get(role, [])}
    if role in members and reached != wanted:
        raise PolicyError(f"the role {role} cannot move: its members ({', '.join(sorted(wanted)) or 'none'}) are not the "
                          f"accounts Keycloak lists for it ({', '.join(sorted(reached)) or 'none'}); press Sync now and try"
                          " again after the sync")


def _subjects(role: str, content: PolicyContent, members: dict[str, list[str]], maps: dict) -> dict[str, list[str]]:
    source = (content.role_sources or {}).get(role)
    if source is not None and source.group:
        if source.group not in maps.get("groups", {}):
            raise PolicyError(f"the role {role} cannot move: its group {source.group} is not in Keycloak")
        _check_same_people(role, maps["groups"][source.group], members, maps)
        return {"groups": [source.group]}
    if source is not None and source.client:
        name = SERVICE_ACCOUNT.format(client=source.client)
        if name not in maps.get("users", {}):
            raise PolicyError(f"the role {role} cannot move: the service account of {source.client} is not in Keycloak")
        _check_same_people(role, [name], members, maps)
        return {"users": [name]}
    names = []
    for email in members.get(role, content.roles.get(role, [])):
        found = [u for u, e in maps.get("users", {}).items() if e == email.lower()]
        if len(found) != 1:
            raise PolicyError(f"the role {role} cannot move: {email} has no one account in Keycloak")
        names += found
    if not names:
        raise PolicyError(f"the role {role} cannot move: it has no member")
    _check_same_people(role, names, members, maps)
    return {"users": sorted(set(names))}


def _merge(into: dict, subjects: dict[str, list[str]], prefix: str = "") -> None:
    for kind, names in subjects.items():
        key = prefix + kind
        into[key] = sorted(set(into.get(key, [])) | set(names))


def to_users_and_groups(content: PolicyContent, members: dict[str, list[str]], maps: dict) -> PolicyContent:
    """The same rights, written with Keycloak users and groups. Raises PolicyError when a role cannot move."""
    data = content.to_data()

    def grant(entry: dict) -> dict:
        if not entry.get("role"):
            return entry
        moved = {k: v for k, v in entry.items() if k != "role"}
        _merge(moved, _subjects(entry["role"], content, members, maps))
        return moved

    def deny(entry: dict) -> dict:
        moved = {k: v for k, v in entry.items() if k not in ("roles", "except_roles")}
        for role in entry.get("roles", []):
            _merge(moved, {"users": ["*"]} if role == "*" else _subjects(role, content, members, maps))
        for role in entry.get("except_roles", []):
            _merge(moved, _subjects(role, content, members, maps), "except_")
        return moved

    data["grants"] = [grant(g) for g in data["grants"]]
    data["location_grants"] = [grant(g) for g in data["location_grants"]]
    data["denies"] = [deny(d) for d in data.get("denies", [])]
    return parse(data)


def role_entries(content: PolicyContent) -> int:
    """How many entries still name a role: since step C OPA gives them nothing (a deny with roles refuses everyone)."""
    data = content.to_data()
    return sum(1 for e in data["grants"] + data["location_grants"] if e.get("role")) + \
        sum(1 for d in data.get("denies", []) if d.get("roles") or d.get("except_roles"))


def names_roles(content: PolicyContent) -> bool:
    """The version still has entries that name roles (the console then offers to move them)."""
    data = content.to_data()
    return any(e.get("role") for e in data["grants"] + data["location_grants"]) or \
        any(d.get("roles") or d.get("except_roles") for d in data.get("denies", []))
