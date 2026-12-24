"""Where the versions of the policy live (doc 14 s8): database `aml_access` on the shared Postgres.

Versions are append-only: the live policy is the highest version, a rollback writes an older content again as a new version,
and triggers refuse UPDATE, DELETE and TRUNCATE (a guard against a bug, not against the owner of the database).
The members read from Keycloak are kept apart, in identity_snapshot (doc 14 s7): one row each time they change, so that the
history of versions holds only what admins changed, and the bundle revision names both (v2.m7).
The connection comes from the libpq variables PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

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


class Store(Protocol):
    def migrate(self) -> None: ...

    def live(self) -> Version | None: ...

    def add_version(self, content: PolicyContent, actor: str, reason: str, based_on: int | None,
                    detail: dict | None = None) -> Version: ...

    def latest_snapshot(self) -> Snapshot | None: ...

    def add_snapshot(self, membership: dict[str, list[str]], flags: list[str], diff: dict) -> Snapshot: ...

    def list_versions(self, limit: int = 50) -> list[Version]: ...

    def get_version(self, number: int) -> Version | None: ...

    def list_events(self, limit: int = 100) -> list[Event]: ...

    def get_draft(self, editor: str) -> Draft | None: ...

    def save_draft(self, editor: str, based_on: int, content: PolicyContent) -> Draft: ...

    def drop_draft(self, editor: str) -> None: ...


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
CREATE OR REPLACE FUNCTION refuse_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is refused', TG_TABLE_NAME, TG_OP;
END $$;
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['policy_version', 'change_event', 'identity_snapshot'] LOOP
        EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', t || '_append_only', t);
        EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION refuse_change()',
                       t || '_append_only', t);
        EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', t || '_no_truncate', t);
        EXECUTE format('CREATE TRIGGER %I BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION refuse_change()',
                       t || '_no_truncate', t);
    END LOOP;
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
            row = conn.execute("SELECT seq, at, membership, flags FROM identity_snapshot ORDER BY seq DESC LIMIT 1").fetchone()
        return _snapshot(row) if row else None

    def add_snapshot(self, membership: dict[str, list[str]], flags: list[str], diff: dict) -> Snapshot:
        body = json.dumps(membership, sort_keys=True)
        with self._connect() as conn, conn.transaction():
            conn.execute("LOCK TABLE identity_snapshot IN SHARE ROW EXCLUSIVE MODE")
            number = conn.execute("SELECT coalesce(max(seq), 0) + 1 FROM identity_snapshot").fetchone()[0]
            row = conn.execute(
                "INSERT INTO identity_snapshot (seq, membership, flags, membership_sha256) VALUES (%s, %s, %s, %s)"
                " RETURNING seq, at, membership, flags",
                (number, body, json.dumps(flags), hashlib.sha256(body.encode()).hexdigest()),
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


def _snapshot(row) -> Snapshot:
    seq, at, membership, flags = row
    load = lambda v: v if isinstance(v, (dict, list)) else json.loads(v)  # noqa: E731
    return Snapshot(seq, at, load(membership), load(flags))


def _version(row) -> Version:
    version, created_at, created_by, reason, based_on, content = row
    data = content if isinstance(content, dict) else json.loads(content)
    return Version(version, created_at, created_by, reason, based_on, parse(data))
