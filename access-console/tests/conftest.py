import gzip
import json
import os
import shutil
from datetime import datetime, timezone
from types import SimpleNamespace
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from aml_access_console import decisions
from aml_access_console.policy import PolicyContent
from aml_access_console.store import Conflict, DecisionQuery, Draft, Event, MachineUse, Snapshot, Version

REPO = Path(__file__).resolve().parents[2]
SEED = REPO / "deploy" / "helm" / "opa" / "files" / "data.json"
LEGACY_SEED = Path(__file__).parent / "legacy_seed.json"


class MemoryStore:
    """The Store protocol in memory, with a switch to act like a Postgres that does not answer."""

    def __init__(self) -> None:
        self.versions: list[Version] = []
        self.snapshots: list[Snapshot] = []
        self.events: list[dict] = []
        self.drafts: dict[str, Draft] = {}
        self.decisions: dict = {}
        self.seqs: dict = {}          # decision_id -> seq, as the bigserial column gives it
        self.exports: list[dict] = []
        self.down = False

    def migrate(self) -> None:
        pass

    def live(self) -> Version | None:
        if self.down:
            raise ConnectionError("database unavailable")
        return self.versions[-1] if self.versions else None

    def add_version(self, content: PolicyContent, actor: str, reason: str, based_on: int | None,
                    detail: dict | None = None) -> Version:
        current = self.versions[-1].version if self.versions else None
        if current != based_on:
            raise Conflict(f"based on {based_on}, live is {current}")
        version = Version((current or 0) + 1, datetime.now(timezone.utc), actor, reason, based_on, content)
        self.versions.append(version)
        self.events.append({**(detail or {}), "kind": "apply", "actor": actor, "version": version.version, "reason": reason})
        return version

    def latest_snapshot(self) -> Snapshot | None:
        if self.down:
            raise ConnectionError("database unavailable")
        return self.snapshots[-1] if self.snapshots else None

    def list_versions(self, limit: int = 50) -> list[Version]:
        return list(reversed(self.versions))[:limit]

    def get_version(self, number: int) -> Version | None:
        return next((v for v in self.versions if v.version == number), None)

    def list_events(self, limit: int = 100) -> list[Event]:
        return [Event(i + 1, datetime.now(timezone.utc), e.get("actor", "keycloak-sync"), e["kind"], e.get("version"), e)
                for i, e in reversed(list(enumerate(self.events)))][:limit]

    def get_draft(self, editor):
        return self.drafts.get(editor)

    def save_draft(self, editor, based_on, content):
        self.drafts[editor] = Draft(editor, based_on, content, datetime.now(timezone.utc))
        return self.drafts[editor]

    def drop_draft(self, editor):
        self.drafts.pop(editor, None)

    def add_snapshot(self, membership, flags, diff, directory=None) -> Snapshot:
        snapshot = Snapshot(len(self.snapshots) + 1, datetime.now(timezone.utc), membership, flags, directory)
        self.snapshots.append(snapshot)
        self.events.append({"kind": "sync", "snapshot": snapshot.seq, "diff": diff})
        return snapshot


    def add_decisions(self, decisions) -> int:
        if self.down:
            raise ConnectionError("database unavailable")
        new = [d for d in decisions if d.decision_id not in self.decisions]
        self.decisions.update((d.decision_id, d) for d in new)
        for d in new:
            self.seqs[d.decision_id] = len(self.seqs) + 1
        return len(new)

    def drop_decisions_before(self, cutoff, exported_only=False) -> int:
        ever = any(e["stream"] == "decisions" for e in self.exports)
        done = self.exported_up_to("decisions") if exported_only or ever else float("inf")
        old = [k for k, d in self.decisions.items() if d.at < cutoff and self.seqs[k] <= done]
        for k in old:
            del self.decisions[k]
        return len(old)

    def search_decisions(self, query: DecisionQuery):
        if self.down:
            raise ConnectionError("database unavailable")
        found = [d for d in self.decisions.values() if d.at >= query.since
                 and query.principal.lower() in d.principal.lower() and query.resource.lower() in d.resource_name.lower()
                 and (not query.privilege or d.privilege == query.privilege)
                 and (query.allowed is None or d.allowed == query.allowed)]
        return sorted(found, key=lambda d: (-d.at.timestamp(), d.decision_id))[:query.limit]

    def oldest_decision(self):
        if self.down:
            raise ConnectionError("database unavailable")
        return min((d.at for d in self.decisions.values()), default=None)

    def exported_up_to(self, stream):
        return max((e["last"] for e in self.exports if e["stream"] == stream), default=0)

    def rows_after(self, stream, after, limit):
        if self.down:
            raise ConnectionError("database unavailable")
        if stream == "decisions":
            rows = [(self.seqs[k], {"decision_id": k, "principal": d.principal, "allowed": d.allowed})
                    for k, d in self.decisions.items()]
        elif stream == "events":
            rows = [(e.id, {"id": e.id, "kind": e.kind, "actor": e.actor}) for e in self.list_events(10 ** 6)]
        else:
            rows = [(v.version, {"version": v.version, "created_by": v.created_by}) for v in self.versions]
        return sorted(r for r in rows if r[0] > after)[:limit]

    def record_export(self, stream, first, last, rows, path, sha256):
        self.exports.append({"stream": stream, "first": first, "last": last, "rows": rows, "path": path, "sha256": sha256})

    def add_review(self, actor, version, detail):
        self.events.append({**detail, "kind": "review", "actor": actor, "version": version})
        return self.list_reviews(1)[0]

    def list_reviews(self, limit=20):
        return [e for e in self.list_events(1000) if e.kind == "review"][:limit]

    def machine_uses(self, since):
        if self.down:
            raise ConnectionError("database unavailable")
        uses: dict = {}
        for d in self.decisions.values():
            if d.allowed and d.principal.startswith("svc-") and d.at >= since:
                key = (d.principal, d.privilege, json.dumps(d.resource, sort_keys=True))
                times, last = uses.get(key, (0, d.at))
                uses[key] = (times + 1, max(last, d.at))
        return [MachineUse(p, priv, json.loads(r), n, last) for (p, priv, r), (n, last) in sorted(uses.items())]


@pytest.fixture
def store() -> MemoryStore:
    return MemoryStore()


@pytest.fixture(scope="session")
def seed() -> dict:
    """The role-era seed (data.json before step C of doc 14 s16.7): most tests read its roles, as older versions hold them."""
    return json.loads(LEGACY_SEED.read_text())


@pytest.fixture
def repo_seed() -> dict:
    """The seed of the repo today: grants and fixed denies that name Keycloak users and groups, no role."""
    return json.loads(SEED.read_text())


@pytest.fixture
def identities() -> dict:
    """The users and groups of the realm file, as the sync reads them (deploy/helm/opa/tests/golden_identities.json)."""
    known = json.loads((REPO / "deploy" / "helm" / "opa" / "tests" / "golden_identities.json").read_text())
    return {"users": known["users"], "groups": known["groups"]}


@pytest.fixture(scope="session")
def keypair() -> tuple[bytes, bytes]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    public = key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    return private, public


@pytest.fixture(scope="session")
def opa_log() -> SimpleNamespace:
    """Decision log events as OPA uploads them (phase 4a): event(n, ...), gz(events), parsed(*events)."""
    now = datetime.now(timezone.utc)
    table = {"id": "t1", "type": "TABLE", "name": "transaction",
             "parents": [{"id": "s1", "type": "SCHEMA", "name": "silver"}, {"id": "c1", "type": "CATALOG", "name": "aml_ibm"}]}

    def event(n, principal="analyst1@aml.local", allow=False, privilege="SELECT", resource=None, at=now,
              path="aml/uc/decision"):
        return {"decision_id": f"d-{n}", "path": path, "timestamp": at.isoformat().replace("+00:00", "Z"),
                "input": {"principal": {"id": "u", "email": principal}, "privilege": privilege,
                          "resource": resource or table},
                "result": {"allow": allow}, "bundles": {"aml-policy": {"revision": "v3.m1"}}, "labels": {"id": "opa"},
                "metrics": {"timer_server_handler_ns": 1}}

    def gz(events):
        return gzip.compress(json.dumps(events).encode())

    def parsed(*events):
        return decisions.parse_upload(gz(list(events)), "gzip").decisions

    return SimpleNamespace(now=now, table=table, event=event, gz=gz, parsed=parsed)


@pytest.fixture
def real_rego(tmp_path, repo_seed):
    """(the opa binary, a policy folder as the OPA chart renders it with bundle.enabled), or skip without opa."""
    opa = os.environ.get("ACCESS_CONSOLE_TEST_OPA") or shutil.which("opa")
    if not opa:
        pytest.skip("no opa binary (ACCESS_CONSOLE_TEST_OPA)")
    rego = tmp_path / "policy"
    rego.mkdir()
    shutil.copyfile(REPO / "deploy" / "helm" / "opa" / "files" / "uc.rego", rego / "uc.rego")
    from aml_access_console.policy import GIT_ONLY
    (rego / "bootstrap.json").write_text(json.dumps({key: repo_seed[key] for key in GIT_ONLY}))
    return opa, rego
