import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from aml_access_console.policy import PolicyContent
from aml_access_console.store import Conflict, Snapshot, Version

REPO = Path(__file__).resolve().parents[2]
SEED = REPO / "deploy" / "helm" / "opa" / "files" / "data.json"


class MemoryStore:
    """The Store protocol in memory, with a switch to act like a Postgres that does not answer."""

    def __init__(self) -> None:
        self.versions: list[Version] = []
        self.snapshots: list[Snapshot] = []
        self.events: list[dict] = []
        self.down = False

    def migrate(self) -> None:
        pass

    def live(self) -> Version | None:
        if self.down:
            raise ConnectionError("database unavailable")
        return self.versions[-1] if self.versions else None

    def add_version(self, content: PolicyContent, actor: str, reason: str, based_on: int | None) -> Version:
        current = self.versions[-1].version if self.versions else None
        if current != based_on:
            raise Conflict(f"based on {based_on}, live is {current}")
        version = Version((current or 0) + 1, datetime.now(timezone.utc), actor, reason, based_on, content)
        self.versions.append(version)
        return version

    def latest_snapshot(self) -> Snapshot | None:
        if self.down:
            raise ConnectionError("database unavailable")
        return self.snapshots[-1] if self.snapshots else None

    def add_snapshot(self, membership, flags, diff) -> Snapshot:
        snapshot = Snapshot(len(self.snapshots) + 1, datetime.now(timezone.utc), membership, flags)
        self.snapshots.append(snapshot)
        self.events.append({"kind": "sync", "snapshot": snapshot.seq, "diff": diff})
        return snapshot


@pytest.fixture
def store() -> MemoryStore:
    return MemoryStore()


@pytest.fixture(scope="session")
def seed() -> dict:
    return json.loads(SEED.read_text())


@pytest.fixture(scope="session")
def keypair() -> tuple[bytes, bytes]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    public = key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    return private, public
