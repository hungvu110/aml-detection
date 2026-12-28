"""HTTP side of the console (doc 14): the signed bundle that OPA pulls, the probes and the metrics.

GET /bundles/aml-policy.tar.gz   OPA only (bearer token). 200 with the live version, 304 when OPA already has it (ETag).
                                 With the Keycloak sync, data.users and data.groups come from the last identity snapshot
                                 (revision vN.mS); since step C of doc 14 s16.7 there is no data.roles.
                                 When Postgres cannot be reached, the last bundle built is served again (doc 14 s11).
POST /logs                       OPA only (bearer token): its decision logs, gzip JSON (decisions.py); stored in decision_log
POST /status                     OPA only (bearer token): its status report, the bundle revision it runs (shown in the pages)
GET /healthz                     the process answers (liveness)
GET /readyz                      a bundle can be served (readiness); shows its revision
GET /metrics                     Prometheus text: versions, bundle requests, the sync (counts and times only, no policy)
/ui, /auth                       the pages, the editor and their Keycloak sign-in, when `ui` is given (web/ui.py)
"""

from __future__ import annotations

import hmac
import logging
import threading
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, Header, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse
from starlette.concurrency import run_in_threadpool

from aml_access_console import bundle, decisions
from aml_access_console.store import Store
from aml_access_console.sync import SyncStatus

BUNDLE_PATH = "/bundles/aml-policy.tar.gz"
RETENTION_EVERY = 3600          # seconds between two drops of the decisions older than RETENTION_DAYS
log = logging.getLogger("aml_access_console")


class BundleCache:
    """The bundle of the live version (and of the last members), built once per pair; kept while Postgres is down."""

    def __init__(self, store: Store, private_key_pem: bytes, use_snapshots: bool) -> None:
        self._store, self._key, self._use_snapshots = store, private_key_pem, use_snapshots
        self._lock = threading.Lock()
        self.current: bundle.Bundle | None = None
        self.content = None  # the PolicyContent of the bundle served now (for the metrics on dated grants)

    def get(self) -> bundle.Bundle | None:
        try:
            live = self._store.live()
            snapshot = (self._store.latest_snapshot()
                        if self._use_snapshots and live is not None else None)
        except Exception:  # noqa: BLE001 - any database error: keep serving what OPA already trusts
            log.exception("cannot read the live version; serving the last bundle built")
            return self.current
        if live is None:
            return None
        key = (live.version, snapshot.seq if snapshot else None)
        with self._lock:
            if self.current is None or (self.current.version, self.current.snapshot) != key:
                maps = (snapshot.directory or {}) if snapshot is not None else {}
                self.current = bundle.build(live.content, live.version, self._key, snapshot=key[1],
                                            users=maps.get("users"), groups=maps.get("groups"))
                self.content = live.content
                log.info("bundle %s built (content sha256 %s)", self.current.revision, live.content_sha256[:12])
            return self.current


class Metrics:
    def __init__(self, status: SyncStatus | None) -> None:
        self.status = status
        self.requests: Counter[int] = Counter()
        self.last_request = 0.0
        self.editor = None  # web.editor.EditorMetrics, when the pages are on
        self.uploads: Counter[int] = Counter()       # POST /logs, by HTTP code
        self.decisions: Counter[str] = Counter()     # decisions received in accepted uploads, by answer (allow, deny)
        self.last_upload = 0.0
        self.opa = decisions.OpaStatus()
        self.archive = None  # audit_export.ExportStatus, when the copy to aml-audit is on

    def render(self, current: bundle.Bundle | None, content=None) -> str:
        lines = []

        def metric(name: str, kind: str, help_: str, samples: list[tuple[str, float]]) -> None:
            lines.extend([f"# HELP {name} {help_}", f"# TYPE {name} {kind}"])
            lines.extend(f"{name}{labels} {value}" for labels, value in samples)

        metric("access_console_live_version", "gauge", "Policy version in the bundle served now (0: none).",
               [("", current.version if current else 0)])
        metric("access_console_identity_snapshot", "gauge", "Identity snapshot in the bundle served now (0: none).",
               [("", (current.snapshot or 0) if current else 0)])
        from aml_access_console.subjects import role_entries
        metric("access_console_live_role_entries", "gauge",
               "Entries of the version served now that still name a role: OPA gives them nothing since step C (doc 14 s16.7).",
               [("", role_entries(content) if content is not None else 0)])
        metric("access_console_bundle_requests_total", "counter", "Bundle requests, by HTTP code.",
               [(f'{{code="{code}"}}', n) for code, n in sorted(self.requests.items())] or [('{code="200"}', 0)])
        metric("access_console_last_bundle_request_timestamp_seconds", "gauge",
               "When OPA last asked for the bundle with the right token.", [("", self.last_request)])
        metric("access_console_decision_uploads_total", "counter", "Decision log uploads of OPA, by HTTP code.",
               [(f'{{code="{code}"}}', n) for code, n in sorted(self.uploads.items())] or [('{code="204"}', 0)])
        metric("access_console_decisions_received_total", "counter",
               "Decisions of OPA received in accepted uploads (a retried one counts again), by answer.",
               [(f'{{result="{r}"}}', self.decisions[r]) for r in ("allow", "deny")])
        metric("access_console_last_decision_upload_timestamp_seconds", "gauge", "When OPA last sent decisions.",
               [("", self.last_upload)])
        metric("access_console_opa_status_timestamp_seconds", "gauge", "When OPA last sent its status.",
               [("", self.opa.received_at)])
        metric("access_console_opa_decision_log_failing", "gauge", "1 when OPA's last status reports a failed upload.",
               [("", 1 if self.opa.decision_log_error else 0)])
        if self.archive is not None:
            a = self.archive
            metric("access_console_audit_export_enabled", "gauge", "1: the console copies its records to aml-audit.",
                   [("", 1)])
            metric("access_console_audit_export_last_success_timestamp_seconds", "gauge",
                   "When the last copy to aml-audit ended without error.", [("", a.last_success)])
            metric("access_console_audit_export_errors_total", "counter", "Copies to aml-audit that failed.",
                   [("", a.errors_total)])
            metric("access_console_audit_export_rows_total", "counter", "Rows copied to aml-audit, by stream.",
                   [(f'{{stream="{s}"}}', a.rows[s]) for s in ("versions", "events", "decisions")])
        if self.status is not None:
            s = self.status
            metric("access_console_sync_last_success_timestamp_seconds", "gauge", "Last complete read of Keycloak.",
                   [("", s.last_success)])
            metric("access_console_sync_last_attempt_timestamp_seconds", "gauge", "Last try to read Keycloak.",
                   [("", s.last_attempt)])
            metric("access_console_sync_errors_total", "counter", "Reads of Keycloak that failed or were refused.",
                   [("", s.errors_total)])
            metric("access_console_membership_changes_total", "counter", "New identity snapshots written.",
                   [("", s.changes_total)])
            metric("access_console_sync_flags", "gauge", "Flags of the last read (missing source, disabled user).",
                   [("", len(s.flags))])
        if content is not None:
            from aml_access_console.web.views import ending

            dated = ending(content, datetime.now(timezone.utc))
            metric("access_console_grants_ending_soon", "gauge", "Dated grants of the live version that end within 7 days.",
                   [("", len(dated["soon"]))])
            metric("access_console_grants_ended", "gauge", "Dated grants of the live version that have ended (to tidy up).",
                   [("", len(dated["ended"]))])
        if self.editor is not None:
            e = self.editor
            metric("access_console_applies_total", "counter", "Versions applied from the editor.", [("", e.applies_total)])
            metric("access_console_sensitive_changes_total", "counter", "Applied versions that touch aml_labels (G5).",
                   [("", e.sensitive_changes_total)])
            metric("access_console_apply_refused_total", "counter", "Apply refused by a check or a missing reason.",
                   [("", e.refused_total)])
        return "\n".join(lines) + "\n"


def create_app(store: Store, private_key_pem: bytes, opa_token: str, sync_status: SyncStatus | None = None,
               ui=None, archive=None) -> FastAPI:
    """`archive`: the audit_export.ExportStatus when the console copies its records to aml-audit; then a decision is
    dropped after its 90 days only once it is in the archive."""
    if not opa_token:
        raise ValueError("the OPA token must not be empty")
    app = FastAPI(title="AML Access Console", docs_url=None, redoc_url=None, openapi_url=None)
    cache = BundleCache(store, private_key_pem, use_snapshots=sync_status is not None)
    metrics = Metrics(sync_status)
    metrics.archive = archive
    expected = f"Bearer {opa_token}".encode()
    retention = {"last": 0.0}

    def from_opa(authorization: str) -> bool:
        return hmac.compare_digest(authorization.encode(), expected)

    def too_big(request: Request) -> bool:
        length = request.headers.get("content-length", "")
        return not length.isdigit() or int(length) > decisions.MAX_BODY

    def store_decisions(found: list[decisions.Decision]) -> int:
        stored = store.add_decisions(found)
        if time.time() - retention["last"] > RETENTION_EVERY:
            retention["last"] = time.time()
            cutoff = datetime.now(timezone.utc) - timedelta(days=decisions.RETENTION_DAYS)
            try:  # the decisions are stored already: a failed clean-up must not make OPA send them again
                dropped = store.drop_decisions_before(cutoff, exported_only=archive is not None)
            except Exception:  # noqa: BLE001
                log.exception("cannot drop the decisions older than %s days; trying again in an hour",
                              decisions.RETENTION_DAYS)
            else:
                if dropped:
                    log.info("%s decisions older than %s days dropped", dropped, decisions.RETENTION_DAYS)
        return stored

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> JSONResponse:
        # Ready while there is a bundle to serve, even one kept from before a Postgres outage: taking the pod out of the
        # Service then would stop OPA from getting the policy it already trusts.
        current = cache.get()
        if current is None:
            return JSONResponse({"status": "no policy version yet"}, status_code=503)
        return JSONResponse({"status": "ok", "live_version": current.version, "revision": current.revision})

    @app.get("/metrics")
    def metrics_text() -> PlainTextResponse:
        return PlainTextResponse(metrics.render(cache.current, cache.content), media_type="text/plain; version=0.0.4")

    @app.get(BUNDLE_PATH)
    def get_bundle(
        authorization: str = Header(default=""),
        if_none_match: str = Header(default=""),
    ) -> Response:
        if not from_opa(authorization):
            metrics.requests[401] += 1
            return Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
        metrics.last_request = time.time()
        current = cache.get()
        if current is None:
            # No version yet (or Postgres down before the first bundle): OPA keeps what it has.
            metrics.requests[503] += 1
            return Response(status_code=503)
        headers = {"ETag": current.etag, "Cache-Control": "no-cache"}
        if if_none_match == current.etag:
            metrics.requests[304] += 1
            return Response(status_code=304, headers=headers)
        metrics.requests[200] += 1
        return Response(current.body, media_type="application/gzip", headers=headers)

    @app.post("/logs")
    async def opa_logs(request: Request, authorization: str = Header(default=""),
                       content_encoding: str = Header(default="")) -> Response:
        if not from_opa(authorization):
            metrics.uploads[401] += 1
            return Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
        if too_big(request):
            metrics.uploads[413] += 1
            return Response(status_code=413)
        try:
            upload = decisions.parse_upload(await request.body(), content_encoding)
        except decisions.UploadError as error:
            metrics.uploads[400] += 1
            log.warning("decision log upload refused: %s", error)
            return Response(status_code=400)
        try:
            await run_in_threadpool(store_decisions, upload.decisions)
        except Exception:  # noqa: BLE001 - Postgres down: OPA keeps the events in its buffer and sends them again
            metrics.uploads[503] += 1
            log.exception("cannot store the decision logs; OPA will send them again")
            return Response(status_code=503)
        metrics.uploads[204] += 1
        metrics.last_upload = time.time()
        metrics.decisions.update("allow" if d.allowed else "deny" for d in upload.decisions)
        return Response(status_code=204)

    @app.post("/status")
    async def opa_status(request: Request, authorization: str = Header(default=""),
                         content_encoding: str = Header(default="")) -> Response:
        if not from_opa(authorization):
            return Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
        if too_big(request):
            return Response(status_code=413)
        try:
            metrics.opa = decisions.read_status(await request.body(), content_encoding, time.time())
        except decisions.UploadError as error:
            log.warning("status report refused: %s", error)
            return Response(status_code=400)
        return Response(status_code=204)

    if ui is not None:
        from aml_access_console.web.ui import mount_ui

        mount_ui(app, store, cache, metrics, sync_status, ui)
    return app
