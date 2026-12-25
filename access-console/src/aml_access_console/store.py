"""Where the versions of the policy live (doc 14 s8): database `aml_access` on the shared Postgres.

Versions are append-only: the live policy is the highest version, a rollback writes an older content again as a new version,
and triggers refuse UPDATE, DELETE and TRUNCATE (a guard against a bug, not against the owner of the database).
The members read from Keycloak are kept apart, in identity_snapshot (doc 14 s7): one row each time they change, so that the
history of versions holds only what admins changed, and the bundle revision names both (v2.m7).
OPA's decisions (phase 4a) are in decision_log: kept 90 days, then dropped; rows are never changed (a trigger refuses UPDATE).
With the copy to aml-audit (audit_export.py), a decision is dropped only once it is in the archive, and audit_export records
each object written there (append-only).
The connection comes from the libpq variables PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from aml_access_console.decisions import Decision
from aml_access_console.policy import PolicyContent, parse


class Conflict(Exception):
    """The draft is based on a version that is no longer live (another Apply came first)."""


@dataclass(frozen=True)
class Version:
    version: int
    created_at: datetime
    created_by: str
    reason: str
    based_on: int | None
    content: PolicyContent

    @property
    def content_sha256(self) -> str:
        return self.content.sha256()


@dataclass(frozen=True)
class Event:
    id: int
    at: datetime
    actor: str
    kind: str
    version: int | None
    detail: dict


@dataclass(frozen=True)
class Draft:
    """An admin's edit in progress (doc 14 s6): a full content based on a version. Not policy until Apply makes it a version."""

    editor: str
    based_on: int
    content: PolicyContent
    updated_at: datetime


@dataclass(frozen=True)
class Snapshot:
    seq: int
    at: datetime
    membership: dict[str, list[str]]
    flags: list[str]
    # The Keycloak maps of doc 14 s16.7: {"users": {username: e-mail}, "groups": {group: [usernames]}}; None in the
    # snapshots written before the console read them.
    directory: dict | None = None


@dataclass(frozen=True)
class DecisionQuery:
    """The filters of the Decision audit page. Empty strings match everything; `allowed` None: both answers."""

    since: datetime
    principal: str = ""      # part of the e-mail
    resource: str = ""       # part of catalog.schema.table
    privilege: str = ""      # exact
    allowed: bool | None = None
    limit: int = 200


@dataclass(frozen=True)
class MachineUse:
    """A right a machine identity used: the same question allowed `times` times, the last at `last`."""

    principal: str
    privilege: str
    resource: dict
    times: int
    last: datetime


class Store(Protocol):
    def migrate(self) -> None: ...

    def live(self) -> Version | None: ...

    def add_version(self, content: PolicyContent, actor: str, reason: str, based_on: int | None,
                    detail: dict | None = None) -> Version: ...

    def latest_snapshot(self) -> Snapshot | None: ...

    def add_snapshot(self, membership: dict[str, list[str]], flags: list[str], diff: dict,
                     directory: dict | None = None) -> Snapshot: ...

    def list_versions(self, limit: int = 50) -> list[Version]: ...

    def get_version(self, number: int) -> Version | None: ...

    def list_events(self, limit: int = 100) -> list[Event]: ...

    def get_draft(self, editor: str) -> Draft | None: ...

    def save_draft(self, editor: str, based_on: int, content: PolicyContent) -> Draft: ...

    def drop_draft(self, editor: str) -> None: ...

    def add_decisions(self, decisions: list[Decision]) -> int: ...

    def drop_decisions_before(self, cutoff: datetime, exported_only: bool = False) -> int: ...

    def search_decisions(self, query: DecisionQuery) -> list[Decision]: ...

    def oldest_decision(self) -> datetime | None: ...

    def machine_uses(self, since: datetime) -> list[MachineUse]: ...

    def add_review(self, actor: str, version: int, detail: dict) -> Event: ...

    def list_reviews(self, limit: int = 20) -> list[Event]: ...

    def exported_up_to(self, stream: str) -> int: ...

    def rows_after(self, stream: str, after: int, limit: int) -> list[tuple[int, dict]]: ...

    def record_export(self, stream: str, first: int, last: int, rows: int, path: str, sha256: str) -> None: ...


SCHEMA = """
CREATE TABLE IF NOT EXISTS policy_version (
    version         integer PRIMARY KEY CHECK (version > 0),
    created_at      timestamptz NOT NULL DEFAULT now(),
    created_by      text NOT NULL CHECK (created_by <> ''),
    reason          text NOT NULL CHECK (reason <> ''),
    based_on        integer REFERENCES policy_version (version),
    content         jsonb NOT NULL,
    content_sha256  text NOT NULL
);
CREATE TABLE IF NOT EXISTS change_event (
    id       bigserial PRIMARY KEY,
    at       timestamptz NOT NULL DEFAULT now(),
    actor    text NOT NULL,
    kind     text NOT NULL,
    version  integer REFERENCES policy_version (version),
    detail   jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE TABLE IF NOT EXISTS identity_snapshot (
    seq                bigint PRIMARY KEY CHECK (seq > 0),
    at                 timestamptz NOT NULL DEFAULT now(),
    membership         jsonb NOT NULL,
    flags              jsonb NOT NULL DEFAULT '[]'::jsonb,
    membership_sha256  text NOT NULL
);
-- An admin's draft (doc 14 s6): one per editor, replaced at each edit, removed by Apply or Discard. Not append-only: a draft is
-- not policy; what Apply makes of it is a version and an event.
CREATE TABLE IF NOT EXISTS policy_draft (
    editor      text PRIMARY KEY,
    based_on    integer NOT NULL REFERENCES policy_version (version),
    content     jsonb NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);
-- OPA's decisions (phase 4a), one row per decision_id (OPA retries a failed upload). Dropped after 90 days, never updated.
CREATE TABLE IF NOT EXISTS decision_log (
    decision_id    text PRIMARY KEY,
    at             timestamptz NOT NULL,
    principal      text NOT NULL,
    privilege      text NOT NULL,
    resource_type  text NOT NULL,
    resource_name  text NOT NULL,
    resource       jsonb NOT NULL,
    allowed        boolean NOT NULL,
    revision       text NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS decision_log_at ON decision_log (at DESC);
CREATE INDEX IF NOT EXISTS decision_log_principal_at ON decision_log (principal, at DESC);
-- The order in which decisions arrived, for the copy to aml-audit: a late upload from OPA's buffer still comes after.
ALTER TABLE decision_log ADD COLUMN IF NOT EXISTS seq bigserial;
-- The Keycloak users and groups of each snapshot (doc 14 s16.7); NULL in the rows written before.
ALTER TABLE identity_snapshot ADD COLUMN IF NOT EXISTS directory jsonb;
CREATE UNIQUE INDEX IF NOT EXISTS decision_log_seq ON decision_log (seq);
-- Each object the console wrote to aml-audit (object lock, 5 years): which rows of which stream, and their hash.
CREATE TABLE IF NOT EXISTS audit_export (
    id          bigserial PRIMARY KEY,
    at          timestamptz NOT NULL DEFAULT now(),
    stream      text NOT NULL,
    first_key   bigint NOT NULL,
    last_key    bigint NOT NULL CHECK (last_key >= first_key),
    rows        integer NOT NULL CHECK (rows > 0),
    path        text NOT NULL,
    sha256      text NOT NULL
);
CREATE INDEX IF NOT EXISTS audit_export_stream ON audit_export (stream, last_key DESC);
CREATE OR REPLACE FUNCTION refuse_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is refused', TG_TABLE_NAME, TG_OP;
END $$;
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['policy_version', 'change_event', 'identity_snapshot', 'audit_export'] LOOP
        EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', t || '_append_only', t);
        EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION refuse_change()',
                       t || '_append_only', t);
        EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', t || '_no_truncate', t);
        EXECUTE format('CREATE TRIGGER %I BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION refuse_change()',
                       t || '_no_truncate', t);
    END LOOP;
    DROP TRIGGER IF EXISTS decision_log_no_update ON decision_log;
    CREATE TRIGGER decision_log_no_update BEFORE UPDATE ON decision_log FOR EACH ROW EXECUTE FUNCTION refuse_change();
END $$;
"""

_COLUMNS = "version, created_at, created_by, reason, based_on, content"


class PostgresStore:
    def __init__(self, conninfo: str = "") -> None:
        self._conninfo = conninfo  # empty: libpq reads PGHOST, PGDATABASE, PGUSER, PGPASSWORD

    def _connect(self):
        import psycopg  # imported here so that the unit tests do not need a database driver

        return psycopg.connect(self._conninfo, connect_timeout=5)

    def migrate(self) -> None:
        with self._connect() as conn:
            conn.execute(SCHEMA)

    def live(self) -> Version | None:
        with self._connect() as conn:
            row = conn.execute(f"SELECT {_COLUMNS} FROM policy_version ORDER BY version DESC LIMIT 1").fetchone()
        return _version(row) if row else None

    def add_version(self, content: PolicyContent, actor: str, reason: str, based_on: int | None,
                    detail: dict | None = None) -> Version:
        """`detail`: what the editor checked (G1 result, G5, the impact), kept in the apply event for the auditor."""
        detail = {**(detail or {}), "reason": reason, "based_on": based_on, "content_sha256": content.sha256()}
        with self._connect() as conn, conn.transaction():
            # One writer at a time; the bundle endpoint only reads and is never blocked.
            conn.execute("LOCK TABLE policy_version IN SHARE ROW EXCLUSIVE MODE")
            current = conn.execute("SELECT max(version) FROM policy_version").fetchone()[0]
            if current != based_on:
                raise Conflict(f"the draft is based on version {based_on}, but the live version is {current}")
            number = (current or 0) + 1
            row = conn.execute(
                "INSERT INTO policy_version (version, created_by, reason, based_on, content, content_sha256)"
                f" VALUES (%s, %s, %s, %s, %s, %s) RETURNING {_COLUMNS}",
                (number, actor, reason, based_on, json.dumps(content.to_data()), content.sha256()),
            ).fetchone()
            conn.execute(
                "INSERT INTO change_event (actor, kind, version, detail) VALUES (%s, 'apply', %s, %s)",
                (actor, number, json.dumps(detail)),
            )
        return _version(row)


    def latest_snapshot(self) -> Snapshot | None:
        with self._connect() as conn:
            row = conn.execute("SELECT seq, at, membership, flags, directory FROM identity_snapshot ORDER BY seq DESC LIMIT 1"
                               ).fetchone()
        return _snapshot(row) if row else None

    def add_snapshot(self, membership: dict[str, list[str]], flags: list[str], diff: dict,
                     directory: dict | None = None) -> Snapshot:
        body = json.dumps(membership, sort_keys=True)
        with self._connect() as conn, conn.transaction():
            conn.execute("LOCK TABLE identity_snapshot IN SHARE ROW EXCLUSIVE MODE")
            number = conn.execute("SELECT coalesce(max(seq), 0) + 1 FROM identity_snapshot").fetchone()[0]
            row = conn.execute(
                "INSERT INTO identity_snapshot (seq, membership, flags, membership_sha256, directory)"
                " VALUES (%s, %s, %s, %s, %s) RETURNING seq, at, membership, flags, directory",
                (number, body, json.dumps(flags), hashlib.sha256(body.encode()).hexdigest(),
                 None if directory is None else json.dumps(directory, sort_keys=True)),
            ).fetchone()
            conn.execute(
                "INSERT INTO change_event (actor, kind, version, detail) VALUES ('keycloak-sync', 'sync', NULL, %s)",
                (json.dumps({"snapshot": number, "diff": diff, "flags": flags}),),
            )
        return _snapshot(row)


    def list_versions(self, limit: int = 50) -> list[Version]:
        with self._connect() as conn:
            rows = conn.execute(f"SELECT {_COLUMNS} FROM policy_version ORDER BY version DESC LIMIT %s", (limit,)).fetchall()
        return [_version(r) for r in rows]

    def get_version(self, number: int) -> Version | None:
        with self._connect() as conn:
            row = conn.execute(f"SELECT {_COLUMNS} FROM policy_version WHERE version = %s", (number,)).fetchone()
        return _version(row) if row else None

    def list_events(self, limit: int = 100) -> list[Event]:
        with self._connect() as conn:
            rows = conn.execute("SELECT id, at, actor, kind, version, detail FROM change_event ORDER BY id DESC LIMIT %s",
                                (limit,)).fetchall()
        return [Event(i, at, actor, kind, version, d if isinstance(d, dict) else json.loads(d))
                for i, at, actor, kind, version, d in rows]


    def get_draft(self, editor: str) -> Draft | None:
        with self._connect() as conn:
            row = conn.execute("SELECT editor, based_on, content, updated_at FROM policy_draft WHERE editor = %s",
                               (editor,)).fetchone()
        if row is None:
            return None
        content = row[2] if isinstance(row[2], dict) else json.loads(row[2])
        return Draft(row[0], row[1], parse(content), row[3])

    def save_draft(self, editor: str, based_on: int, content: PolicyContent) -> Draft:
        with self._connect() as conn:
            row = conn.execute(
                "INSERT INTO policy_draft (editor, based_on, content) VALUES (%s, %s, %s)"
                " ON CONFLICT (editor) DO UPDATE SET based_on = EXCLUDED.based_on, content = EXCLUDED.content,"
                " updated_at = now() RETURNING updated_at",
                (editor, based_on, json.dumps(content.to_data()))).fetchone()
        return Draft(editor, based_on, content, row[0])

    def drop_draft(self, editor: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM policy_draft WHERE editor = %s", (editor,))


    def add_decisions(self, decisions: list[Decision]) -> int:
        """The new ones only (a decision_id already stored is skipped); returns how many were stored."""
        if not decisions:
            return 0
        rows = [{"decision_id": d.decision_id, "at": d.at.isoformat(), "principal": d.principal, "privilege": d.privilege,
                 "resource_type": d.resource.get("type", ""), "resource_name": d.resource_name, "resource": d.resource,
                 "allowed": d.allowed, "revision": d.revision} for d in decisions]
        with self._connect() as conn, conn.transaction():
            # One upload at a time, so that seq follows the order of commits: the copy to aml-audit reads seq in order and
            # must never pass a decision whose transaction had not committed yet.
            conn.execute("LOCK TABLE decision_log IN SHARE ROW EXCLUSIVE MODE")
            cursor = conn.execute(
                "INSERT INTO decision_log (decision_id, at, principal, privilege, resource_type, resource_name, resource,"
                " allowed, revision) SELECT decision_id, at, principal, privilege, resource_type, resource_name, resource,"
                " allowed, revision FROM jsonb_to_recordset(%s::jsonb) AS r(decision_id text, at timestamptz,"
                " principal text, privilege text, resource_type text, resource_name text, resource jsonb, allowed boolean,"
                " revision text) ON CONFLICT (decision_id) DO NOTHING", (json.dumps(rows),))
            return cursor.rowcount

    def drop_decisions_before(self, cutoff: datetime, exported_only: bool = False) -> int:
        """Keeps what is not in aml-audit yet, however old (the archive must not miss a decision): when `exported_only`
        (the copy is on), and as soon as anything was ever archived, so turning the copy off later does not drop a backlog."""
        archived = "(SELECT max(last_key) FROM audit_export WHERE stream = 'decisions')"
        guard = f"seq <= coalesce({archived}, 0)" if exported_only else f"({archived} IS NULL OR seq <= {archived})"
        with self._connect() as conn:
            return conn.execute(f"DELETE FROM decision_log WHERE at < %s AND {guard}", (cutoff,)).rowcount

    def search_decisions(self, query: DecisionQuery) -> list[Decision]:
        where, args = ["at >= %s"], [query.since]
        if query.principal:
            where.append("principal ILIKE %s")
            args.append(f"%{_like(query.principal)}%")
        if query.resource:
            where.append("resource_name ILIKE %s")
            args.append(f"%{_like(query.resource)}%")
        if query.privilege:
            where.append("privilege = %s")
            args.append(query.privilege)
        if query.allowed is not None:
            where.append("allowed = %s")
            args.append(query.allowed)
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT decision_id, at, principal, privilege, resource, allowed, revision FROM decision_log"
                f" WHERE {' AND '.join(where)} ORDER BY at DESC, decision_id LIMIT %s", (*args, query.limit)).fetchall()
        return [Decision(i, at, p, priv, r if isinstance(r, dict) else json.loads(r), a, rev)
                for i, at, p, priv, r, a, rev in rows]

    def oldest_decision(self) -> datetime | None:
        with self._connect() as conn:
            return conn.execute("SELECT min(at) FROM decision_log").fetchone()[0]

    def machine_uses(self, since: datetime) -> list[MachineUse]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT principal, privilege, resource, count(*), max(at) FROM decision_log"
                " WHERE allowed AND principal LIKE 'svc-%%' AND at >= %s GROUP BY principal, privilege, resource"
                " ORDER BY principal, privilege", (since,)).fetchall()
        return [MachineUse(p, priv, r if isinstance(r, dict) else json.loads(r), n, last) for p, priv, r, n, last in rows]

    def add_review(self, actor: str, version: int, detail: dict) -> Event:
        """The MLRO's sign-off of the access review (phase 4b): an event like the others, so append-only too."""
        with self._connect() as conn:
            row = conn.execute("INSERT INTO change_event (actor, kind, version, detail) VALUES (%s, 'review', %s, %s)"
                               " RETURNING id, at", (actor, version, json.dumps(detail))).fetchone()
        return Event(row[0], row[1], actor, "review", version, detail)

    def list_reviews(self, limit: int = 20) -> list[Event]:
        with self._connect() as conn:
            rows = conn.execute("SELECT id, at, actor, kind, version, detail FROM change_event WHERE kind = 'review'"
                                " ORDER BY id DESC LIMIT %s", (limit,)).fetchall()
        return [Event(i, at, actor, kind, version, d if isinstance(d, dict) else json.loads(d))
                for i, at, actor, kind, version, d in rows]

    def exported_up_to(self, stream: str) -> int:
        with self._connect() as conn:
            return conn.execute("SELECT coalesce(max(last_key), 0) FROM audit_export WHERE stream = %s",
                                (stream,)).fetchone()[0]

    def rows_after(self, stream: str, after: int, limit: int) -> list[tuple[int, dict]]:
        """The rows of a stream after the key `after`, in order: (key, the row as it is archived)."""
        sql = EXPORT_SQL[stream]
        with self._connect() as conn:
            rows = conn.execute(sql, (after, limit)).fetchall()
        return [(key, row if isinstance(row, dict) else json.loads(row)) for key, row in rows]

    def record_export(self, stream: str, first: int, last: int, rows: int, path: str, sha256: str) -> None:
        with self._connect() as conn:
            conn.execute("INSERT INTO audit_export (stream, first_key, last_key, rows, path, sha256)"
                         " VALUES (%s, %s, %s, %s, %s, %s)", (stream, first, last, rows, path, sha256))


# What each stream of the archive holds, keyed by a number that only grows (audit_export.py).
EXPORT_SQL = {
    "decisions": "SELECT seq, jsonb_build_object('decision_id', decision_id, 'at', at, 'principal', principal,"
                 " 'privilege', privilege, 'resource', resource, 'allowed', allowed, 'revision', revision)"
                 " FROM decision_log WHERE seq > %s ORDER BY seq LIMIT %s",
    # Events are written by several paths at once (apply, sync, review), so one with a smaller id may commit later: only
    # the ids below the first one of the last 5 minutes are taken.
    "events": "SELECT id, jsonb_build_object('id', id, 'at', at, 'actor', actor, 'kind', kind, 'version', version,"
              " 'detail', detail) FROM change_event WHERE id > %s AND id < coalesce((SELECT min(id) FROM change_event"
              " WHERE at >= now() - interval '5 minutes'), 9223372036854775807) ORDER BY id LIMIT %s",
    "versions": "SELECT version, jsonb_build_object('version', version, 'created_at', created_at, 'created_by', created_by,"
                " 'reason', reason, 'based_on', based_on, 'content', content, 'content_sha256', content_sha256)"
                " FROM policy_version WHERE version > %s ORDER BY version LIMIT %s",
}


def _like(text: str) -> str:
    """A filter typed in the page, matched literally: % and _ are not wildcards."""
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _snapshot(row) -> Snapshot:
    seq, at, membership, flags, directory = row
    load = lambda v: v if isinstance(v, (dict, list)) else json.loads(v)  # noqa: E731
    return Snapshot(seq, at, load(membership), load(flags), None if directory is None else load(directory))


def _version(row) -> Version:
    version, created_at, created_by, reason, based_on, content = row
    data = content if isinstance(content, dict) else json.loads(content)
    return Version(version, created_at, created_by, reason, based_on, parse(data))
