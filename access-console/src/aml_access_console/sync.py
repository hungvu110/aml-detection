"""Members of each role, read from Keycloak (doc 14 s7, phase 2).

Every SYNC_SECONDS the console reads, for each role of `role_sources`, the members of its group or the service account of
its client, and writes a new identity_snapshot when the result differs from the last one. The bundle then serves these
members as data.roles (revision v<version>.m<snapshot>). Guards, so that a mistake in Keycloak or a failed read cannot take
rights away by itself:

  - Keycloak cannot be read: nothing is written; the last snapshot stays (the alert fires after 30 minutes).
  - A mapped group or client is not found, or a service account is disabled: that role keeps its last members, with a flag.
  - A disabled user, or a user without an e-mail, is left out, with a flag.
  - A result where every role taken from a group is empty, while some had members, is refused as a whole: it looks like a
    failure (a client that lost query-groups, another realm) rather than everyone leaving at once.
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


def sync_once(store: Store, directory: Directory, status: SyncStatus) -> Snapshot | None:
    """One read of Keycloak. Returns the new snapshot, or None when nothing changed or there is no role_sources yet."""
    status.last_attempt = time.time()
    live = store.live()
    if live is None or live.content.role_sources is None:
        return None
    last = store.latest_snapshot()
    before = last.membership if last else {role: live.content.roles[role] for role in live.content.role_sources}
    membership, flags = resolve(directory, live.content.role_sources, before)
    groups = [role for role, source in live.content.role_sources.items() if source.group is not None]
    if any(before.get(role) for role in groups) and not any(membership.get(role) for role in groups):
        raise SyncRefused("every role taken from a group came back empty; the last members are kept")
    mapped = {source.group for source in live.content.role_sources.values() if source.group}
    status.unmapped_groups = sorted(set(directory.group_names()) - mapped)
    status.flags = flags
    if last is not None and last.membership == membership:
        status.last_success = time.time()
        return None
    changes = diff(before, membership)
    snapshot = store.add_snapshot(membership, flags, changes)
    status.last_success = time.time()   # only once nothing more can fail: a failed write is not a good read
    status.changes_total += 1
    log.info("members from Keycloak: snapshot %s, %s", snapshot.seq, changes or "same as the version")
    return snapshot


def _failed(status: SyncStatus, error: Exception) -> None:
    status.errors_total, status.last_error, status.last_failure = status.errors_total + 1, str(error), time.time()


def run(store: Store, directory: Directory, status: SyncStatus, stop: threading.Event, every: float = 60) -> None:
    """sync_once every `every` seconds (or at once when `status.wake` is set: "Sync now") until `stop` is set; an error is
    counted and the next round tries again."""
    while not stop.is_set():
        try:
            sync_once(store, directory, status)
        except (KeycloakError, SyncRefused) as error:
            _failed(status, error)
            log.warning("Keycloak sync: %s", error)
        except Exception as error:  # noqa: BLE001 - Postgres or anything else: keep going
            _failed(status, error)
            log.exception("Keycloak sync failed")
        status.wake.wait(every)
        status.wake.clear()
