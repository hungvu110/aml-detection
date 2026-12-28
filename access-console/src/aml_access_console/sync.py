"""What Keycloak holds, read for the policies (doc 14 s7, s16.7).

Every SYNC_SECONDS the console reads every user and group of the realm, and for an older version the members of each role of
`role_sources`, and writes a new identity_snapshot when the result differs from the last one. The bundle then serves the
users and groups as data.users and data.groups (revision v<version>.m<snapshot>); since step C OPA reads no role. Guards, so that a mistake in Keycloak or a failed read cannot take
rights away by itself:

  - Keycloak cannot be read: nothing is written; the last snapshot stays (the alert fires after 30 minutes).
  - A mapped group or client is not found, or a service account is disabled: that role keeps its last members, with a flag.
  - A disabled user, or a user without an e-mail, is left out, with a flag.
  - A result where every role taken from a group is empty, while some had members, is refused as a whole: it looks like a
    failure (a client that lost query-groups, another realm) rather than everyone leaving at once.

The same read keeps the Keycloak maps of doc 14 s16.7 in the snapshot, for the grants that name users and groups: every user
of the realm (username -> e-mail in lower case, the service accounts included) and every top-level group (name -> usernames).
A disabled user or one without an e-mail is left out of both (listed in SyncStatus.left_out, not flagged: Unity Catalog
names who asks by the e-mail, so such an account never asks OPA; the airflow client's service account has none). A read with no user at all, while the last one had
some, is refused as a whole too.
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field

from aml_access_console.keycloak import Directory, KeycloakError
from aml_access_console.policy import RoleSource
from aml_access_console.store import Snapshot, Store

log = logging.getLogger("aml_access_console")


class SyncRefused(Exception):
    """The result looks like a failure of Keycloak rather than a change of members; nothing is written."""


@dataclass
class SyncStatus:
    """What /metrics shows about the sync."""

    last_attempt: float = 0.0
    last_success: float = 0.0
    errors_total: int = 0
    changes_total: int = 0
    flags: list[str] = field(default_factory=list)
    unmapped_groups: list[str] = field(default_factory=list)
    left_out: list[str] = field(default_factory=list)   # accounts kept out of the Keycloak maps, with why
    last_error: str = ""
    last_failure: float = 0.0
    wake: threading.Event = field(default_factory=threading.Event)  # "Sync now"

    @property
    def failing(self) -> bool:
        """The last read failed: no good read since. An older failure (Keycloak starting after the console) is history."""
        return self.last_failure > self.last_success


def _members(role: str, users: list[dict], flags: list[str]) -> list[str]:
    emails = []
    for user in users:
        name = user.get("username", "?")
        if not user.get("enabled", True):
            flags.append(f"{role}: user {name} is disabled and left out")
        elif not user.get("email"):
            flags.append(f"{role}: user {name} has no e-mail and is left out")
        else:
            emails.append(user["email"])
    return sorted(set(emails))


def resolve(directory: Directory, sources: dict[str, RoleSource],
            last: dict[str, list[str]]) -> tuple[dict[str, list[str]], list[str]]:
    """Members per role, and the flags; `last` gives the members a role keeps when its source cannot be found."""
    membership: dict[str, list[str]] = {}
    flags: list[str] = []
    for role, source in sorted(sources.items()):
        if source.group is not None:
            users = directory.group_members(source.group)
            if users is None:
                flags.append(f"{role}: group {source.group} not found; its last members are kept")
                membership[role] = sorted(last.get(role, []))
            else:
                membership[role] = _members(role, users, flags)
            continue
        account = directory.service_account(source.client)
        if account is None or not account.get("email") or not account.get("enabled", True):
            flags.append(f"{role}: the service account of client {source.client} is missing, disabled or has no e-mail;"
                         " its last members are kept")
            membership[role] = sorted(last.get(role, []))
        else:
            membership[role] = [account["email"]]
    return membership, flags


def diff(old: dict[str, list[str]], new: dict[str, list[str]]) -> dict[str, dict[str, list[str]]]:
    changes = {}
    for role in sorted(set(old) | set(new)):
        added = sorted(set(new.get(role, [])) - set(old.get(role, [])))
        removed = sorted(set(old.get(role, [])) - set(new.get(role, [])))
        if added or removed:
            changes[role] = {"added": added, "removed": removed}
    return changes


def read_directory(directory: Directory) -> tuple[dict, list[str]]:
    """The Keycloak maps: {"users": {username: e-mail}, "groups": {group: [usernames]}}, and the accounts left out."""
    users: dict[str, str] = {}
    left_out: list[str] = []
    for user in directory.users():
        name = user.get("username", "?")
        if not user.get("enabled", True):
            left_out.append(f"{name} (disabled)")
        elif not user.get("email"):
            left_out.append(f"{name} (no e-mail)")
        else:
            users[name] = user["email"].lower()
    groups = {}
    for group in directory.group_names():
        members = directory.group_members(group) or []
        groups[group] = sorted({m["username"] for m in members if m.get("username") in users})
    return {"users": dict(sorted(users.items())), "groups": groups}, left_out


def _groups_named(content) -> set[str]:
    data = content.to_data()
    entries = [*data["grants"], *data["location_grants"], *data.get("denies", [])]
    return {g for e in entries for key in ("groups", "except_groups") for g in e.get(key, []) if g != "*"}


def directory_diff(old: dict | None, new: dict) -> dict[str, dict[str, list[str]]]:
    """What changed in the maps, in the shape of the role diff: "users" and one entry "group <name>" per changed group."""
    old = old or {"users": {}, "groups": {}}
    changes = {}
    added = sorted(set(new["users"]) - set(old["users"]))
    removed = sorted(set(old["users"]) - set(new["users"]))
    if added or removed:
        changes["users"] = {"added": added, "removed": removed}
    for name in sorted(set(old["users"]) & set(new["users"])):
        if old["users"][name] != new["users"][name]:   # a new e-mail moves the user's rights to whoever asks with it
            changes[f"user {name}"] = {"added": [new["users"][name]], "removed": [old["users"][name]]}
    for group in sorted(set(old["groups"]) | set(new["groups"])):
        was, now = set(old["groups"].get(group, [])), set(new["groups"].get(group, []))
        if was != now:
            changes[f"group {group}"] = {"added": sorted(now - was), "removed": sorted(was - now)}
    return changes


def _deny_groups(content, fixed_denies: list[dict]) -> set[str]:
    """The groups a deny names, the console's and the fixed ones of Git: they keep their last members when Keycloak loses
    them, or the deny would quietly reach no one."""
    entries = [*content.to_data().get("denies", []), *fixed_denies]
    return {g for e in entries for key in ("groups", "except_groups") for g in e.get(key, []) if g != "*"}


def sync_once(store: Store, directory: Directory, status: SyncStatus, fixed_denies: list[dict] | None = None) -> Snapshot | None:
    """One read of Keycloak. Returns the new snapshot, or None when nothing changed or there is no version yet."""
    status.last_attempt = time.time()
    live = store.live()
    if live is None:
        return None
    last = store.latest_snapshot()
    sources = live.content.role_sources or {}   # older versions only: since step C roles are not served
    before = last.membership if last else {role: live.content.roles.get(role, []) for role in sources}
    membership, flags = resolve(directory, sources, before)
    groups = [role for role, source in sources.items() if source.group is not None]
    if any(before.get(role) for role in groups) and not any(membership.get(role) for role in groups):
        raise SyncRefused("every role taken from a group came back empty; the last members are kept")
    try:
        maps, left_out = read_directory(directory)
    except KeycloakError as error:
        # The roles are read already: a failure on the maps alone must not freeze their changes (an offboarded user).
        maps, left_out = (last.directory if last else None), status.left_out
        flags = flags + [f"Keycloak users and groups could not be read ({error}); the last ones are kept"]
    else:
        humans = [u for u in maps["users"] if not u.startswith("service-account-")]
        old = (last.directory or {}) if last else {}
        had = [u for u in old.get("users", {}) if not u.startswith("service-account-")]
        if had and not humans:
            raise SyncRefused("Keycloak answered with no user at all; the last users and groups are kept")
        if any(old.get("groups", {}).values()) and not any(maps["groups"].values()):
            raise SyncRefused("every group came back empty; the last users and groups are kept")
        kept = _deny_groups(live.content, fixed_denies or []) - set(maps["groups"])
        for group in sorted(kept & set(old.get("groups", {}))):
            maps["groups"][group] = old["groups"][group]
            flags = flags + [f"group {group} is named by a deny but not found in Keycloak: it keeps its last members"]
        named = _groups_named(live.content) | _deny_groups(live.content, fixed_denies or [])
        flags = flags + [f"group {g} is named by the policy but not found in Keycloak: it reaches no one"
                         for g in sorted(named - set(maps["groups"]))]
    mapped = {source.group for source in sources.values() if source.group}
    status.unmapped_groups = sorted(set((maps or {}).get("groups", {})) - mapped)
    status.flags, status.left_out = flags, left_out
    if last is not None and last.membership == membership and last.directory == maps:
        status.last_success = time.time()
        return None
    changes = {**diff(before, membership), **(directory_diff(last.directory if last else None, maps) if maps else {})}
    snapshot = store.add_snapshot(membership, flags, changes, maps)
    status.last_success = time.time()   # only once nothing more can fail: a failed write is not a good read
    status.changes_total += 1
    log.info("members from Keycloak: snapshot %s, %s", snapshot.seq, changes or "same as the version")
    return snapshot


def _failed(status: SyncStatus, error: Exception) -> None:
    status.errors_total, status.last_error, status.last_failure = status.errors_total + 1, str(error), time.time()


def run(store: Store, directory: Directory, status: SyncStatus, stop: threading.Event, every: float = 60,
        fixed_denies: list[dict] | None = None) -> None:
    """sync_once every `every` seconds (or at once when `status.wake` is set: "Sync now") until `stop` is set; an error is
    counted and the next round tries again."""
    while not stop.is_set():
        try:
            sync_once(store, directory, status, fixed_denies)
        except (KeycloakError, SyncRefused) as error:
            _failed(status, error)
            log.warning("Keycloak sync: %s", error)
        except Exception as error:  # noqa: BLE001 - Postgres or anything else: keep going
            _failed(status, error)
            log.exception("Keycloak sync failed")
        status.wake.wait(every)
        status.wake.clear()
