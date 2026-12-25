"""OPA's decision logs, sent to the console (doc 14 s8, phase 4a).

OPA uploads its decisions every 5 to 10 s (deploy/helm/opa/files/bundle.yaml): POST /logs, a gzip-compressed JSON array of
events. Only the questions of Unity Catalog (path aml/uc/decision) are kept, and of each only what the audit needs: when, who,
which privilege on which resource, the answer and the bundle revision. OPA retries an upload that failed, so a decision is
stored once by its decision_id.
"""

from __future__ import annotations

import json
import zlib
from dataclasses import dataclass, field
from datetime import datetime

UC_PATH = "aml/uc/decision"
CONSOLE_PRINCIPAL_ID = "access-check"   # the console's own Access check (cli._ask_opa): not an access, not stored
MAX_BODY = 4 * 1024 * 1024        # bytes once decompressed: OPA sends at most 32 KiB compressed by default
RETENTION_DAYS = 90               # doc 14 s8; the long-term copy goes to aml-audit (a later PR)


class UploadError(Exception):
    """The body is not a decision log upload (not gzip, too big, not a JSON array)."""


@dataclass(frozen=True)
class Decision:
    decision_id: str
    at: datetime
    principal: str
    privilege: str
    resource: dict           # {type, name, parents: [{type, name}]}, as Unity Catalog asked, without the ids
    allowed: bool
    revision: str

    @property
    def resource_name(self) -> str:
        return resource_name(self.resource)


def resource_name(resource: dict) -> str:
    """catalog.schema.table, from the parents up; a location by its own name; the metastore as "metastore"."""
    names = [p.get("name", "") for p in reversed(resource.get("parents", []))] + [resource.get("name", "")]
    return ".".join(n for n in names if n) or resource.get("type", "").lower()


@dataclass
class UploadResult:
    decisions: list[Decision] = field(default_factory=list)
    skipped: int = 0         # other paths, or events without the fields of a UC question


def decompress(body: bytes, encoding: str) -> bytes:
    if "gzip" not in encoding.lower():
        if len(body) > MAX_BODY:
            raise UploadError("too big")
        return body
    inflater = zlib.decompressobj(wbits=31)
    try:
        out = inflater.decompress(body, MAX_BODY + 1)
    except zlib.error as error:
        raise UploadError(f"not gzip: {error}") from error
    if len(out) > MAX_BODY or inflater.unconsumed_tail:
        raise UploadError("too big once decompressed")
    return out


def _text(value, limit: int) -> str | None:
    """A string Postgres can store (no NUL, no lone surrogate), cut to `limit`; anything else is None."""
    if not isinstance(value, str) or "\x00" in value:
        return None
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return value[:limit]


def _resource(raw) -> dict | None:
    if not isinstance(raw, dict) or _text(raw.get("type"), 40) is None:
        return None
    parents = raw.get("parents") or []
    if not isinstance(parents, list) or len(parents) > 4:
        return None
    resource = {"type": _text(raw["type"], 40), "parents": []}
    for parent in parents:
        kind, name = (_text(parent.get("type"), 40), _text(parent.get("name", ""), 256)) if isinstance(parent, dict) \
            else (None, None)
        if kind is None or name is None:
            return None
        resource["parents"].append({"type": kind, "name": name})
    if "name" in raw:
        name = _text(raw["name"], 256)
        if name is None:
            return None
        resource["name"] = name
    return resource


def _event(raw) -> Decision | None:
    """One event, or None when it is not a question of Unity Catalog or is malformed: a bad event is skipped, never the batch
    (OPA would send the same batch again and again)."""
    if not isinstance(raw, dict) or raw.get("path") != UC_PATH:
        return None
    given = raw.get("input")
    if not isinstance(given, dict) or not isinstance(given.get("principal"), dict):
        return None
    if given["principal"].get("id") == CONSOLE_PRINCIPAL_ID:
        return None
    principal, privilege = _text(given["principal"].get("email"), 320), _text(given.get("privilege"), 64)
    decision_id, stamp = _text(raw.get("decision_id"), 64), _text(raw.get("timestamp"), 40)
    resource = _resource(given.get("resource"))
    if not (principal and privilege and decision_id and stamp) or resource is None:
        return None
    try:
        at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        return None
    if at.tzinfo is None:
        return None
    result = raw.get("result")
    allowed = isinstance(result, dict) and result.get("allow") is True   # anything else was not an allow
    bundles = raw.get("bundles") if isinstance(raw.get("bundles"), dict) else {}
    ours = bundles.get("aml-policy") if isinstance(bundles.get("aml-policy"), dict) else {}
    return Decision(decision_id, at, principal, privilege, resource, allowed, _text(ours.get("revision", ""), 64) or "")


def _json(body: bytes, encoding: str):
    try:
        return json.loads(decompress(body, encoding))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as error:
        raise UploadError(f"not JSON: {error}") from error


def parse_upload(body: bytes, encoding: str) -> UploadResult:
    events = _json(body, encoding)
    if not isinstance(events, list):
        raise UploadError("not a JSON array")
    result = UploadResult()
    for raw in events:
        decision = _event(raw)
        if decision is None:
            result.skipped += 1
        else:
            result.decisions.append(decision)
    return result


@dataclass
class OpaStatus:
    """The last status report of OPA (POST /status): which bundle revision it runs, and whether its uploads fail."""

    received_at: float = 0.0
    active_revision: str = ""
    last_activation: str = ""
    decision_log_error: str = ""


def read_status(body: bytes, encoding: str, now: float) -> OpaStatus:
    report = _json(body, encoding)
    if not isinstance(report, dict):
        raise UploadError("not a JSON object")
    bundles = report.get("bundles") if isinstance(report.get("bundles"), dict) else {}
    bundle = bundles.get("aml-policy") if isinstance(bundles.get("aml-policy"), dict) else {}
    logs = report.get("decision_logs") if isinstance(report.get("decision_logs"), dict) else {}
    return OpaStatus(received_at=now, active_revision=str(bundle.get("active_revision", ""))[:64],
                     last_activation=str(bundle.get("last_successful_activation", ""))[:40],
                     decision_log_error=str(logs.get("code", ""))[:64])
