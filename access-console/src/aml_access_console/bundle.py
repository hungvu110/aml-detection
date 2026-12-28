"""The signed OPA bundle that the console serves (doc 14 s6 and s8).

A gzipped tar with three files:
  /data.json          grants, location_grants, denies, users, groups (the bundle's roots; no roles since step C)
  /.manifest          {"revision": "v<version>", "roots": [...]}
  /.signatures.json   one RS256 JWT that lists the SHA-256 of the two files above

OPA hashes a JSON file in its canonical form (keys sorted, no spaces), so the hashes are taken over canonical_json, whatever
the layout of the bytes in the tar. Checked against OPA 1.23 (it refuses the bundle when the key or a hash does not match).
The bytes are deterministic for one version and one key: the same version always has the same ETag.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import tarfile
from dataclasses import dataclass
from typing import Any

import jwt

from aml_access_console.policy import ROOTS, PolicyContent, canonical_json

KEY_ID = "console"  # OPA: keys.console and bundles.aml-policy.signing.keyid


@dataclass(frozen=True)
class Bundle:
    version: int
    snapshot: int | None
    body: bytes
    etag: str

    @property
    def revision(self) -> str:
        return revision(self.version, self.snapshot)


def revision(version: int, snapshot: int | None = None) -> str:
    """v<version of the policy>, and .m<snapshot of the Keycloak members> once the sync runs: v2.m7 (doc 14 s7)."""
    return f"v{version}" if snapshot is None else f"v{version}.m{snapshot}"


def _tar_member(tar: tarfile.TarFile, name: str, payload: bytes) -> None:
    info = tarfile.TarInfo(name)
    info.size, info.mtime, info.mode = len(payload), 0, 0o644
    tar.addfile(info, io.BytesIO(payload))


def _signature(files: dict[str, Any], private_key_pem: bytes) -> str:
    claims = {
        "files": [
            {"name": name, "hash": hashlib.sha256(canonical_json(value)).hexdigest(), "algorithm": "SHA-256"}
            for name, value in files.items()
        ],
        "keyid": KEY_ID,
    }
    return jwt.encode(claims, private_key_pem, algorithm="RS256", headers={"kid": KEY_ID})


def build(content: PolicyContent, version: int, private_key_pem: bytes,
          roles: dict[str, list[str]] | None = None, snapshot: int | None = None,
          users: dict[str, str] | None = None, groups: dict[str, list[str]] | None = None) -> Bundle:
    """`roles` and `snapshot`: the members read from Keycloak (doc 14 s7), in place of those written in the version; `users`
    and `groups`: the Keycloak maps of that snapshot (doc 14 s16.7)."""
    files: dict[str, Any] = {
        "data.json": content.bundle_data(roles, users, groups),
        ".manifest": {"revision": revision(version, snapshot), "roots": list(ROOTS)},
    }
    signatures = {"signatures": [_signature(files, private_key_pem)]}
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for name, value in files.items():
            _tar_member(tar, "/" + name, json.dumps(value, indent=1, sort_keys=True).encode())
        _tar_member(tar, "/.signatures.json", json.dumps(signatures).encode())
    body = gzip.compress(raw.getvalue(), mtime=0)
    etag = f'"{revision(version, snapshot)}-{hashlib.sha256(body).hexdigest()[:16]}"'
    return Bundle(version=version, snapshot=snapshot, body=body, etag=etag)
