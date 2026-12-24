"""HTTP side of the console, phase 1 of doc 14: the signed bundle that OPA pulls, and the probes.

GET /bundles/aml-policy.tar.gz   OPA only (bearer token). 200 with the live version, 304 when OPA already has it (ETag).
                                 When Postgres cannot be reached, the last bundle built is served again (doc 14 s11).
GET /healthz                     the process answers (liveness)
GET /readyz                      a bundle can be served (readiness); shows its version number
"""

from __future__ import annotations

import hmac
import logging
import threading

from fastapi import FastAPI, Header, Response
from fastapi.responses import JSONResponse

from aml_access_console import bundle
from aml_access_console.store import Store

BUNDLE_PATH = "/bundles/aml-policy.tar.gz"
log = logging.getLogger("aml_access_console")


class BundleCache:
    """The bundle of the live version, built once per version; kept to serve OPA while Postgres is down."""

    def __init__(self, store: Store, private_key_pem: bytes) -> None:
        self._store, self._key = store, private_key_pem
        self._lock = threading.Lock()
        self._current: bundle.Bundle | None = None

    def get(self) -> bundle.Bundle | None:
        try:
            live = self._store.live()
        except Exception:  # noqa: BLE001 - any database error: keep serving what OPA already trusts
            log.exception("cannot read the live version; serving the last bundle built")
            return self._current
        if live is None:
            return None
        with self._lock:
            if self._current is None or self._current.version != live.version:
                self._current = bundle.build(live.content, live.version, self._key)
                log.info("bundle %s built (content sha256 %s)", self._current.revision, live.content_sha256[:12])
            return self._current


def create_app(store: Store, private_key_pem: bytes, opa_token: str) -> FastAPI:
    if not opa_token:
        raise ValueError("the OPA token must not be empty")
    app = FastAPI(title="AML Access Console", docs_url=None, redoc_url=None, openapi_url=None)
    cache = BundleCache(store, private_key_pem)
    expected = f"Bearer {opa_token}".encode()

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
        return JSONResponse({"status": "ok", "live_version": current.version})

    @app.get(BUNDLE_PATH)
    def get_bundle(
        authorization: str = Header(default=""),
        if_none_match: str = Header(default=""),
    ) -> Response:
        if not hmac.compare_digest(authorization.encode(), expected):
            return Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
        current = cache.get()
        if current is None:
            # No version yet (or Postgres down before the first bundle): OPA keeps what it has.
            return Response(status_code=503)
        headers = {"ETag": current.etag, "Cache-Control": "no-cache"}
        if if_none_match == current.etag:
            return Response(status_code=304, headers=headers)
        return Response(current.body, media_type="application/gzip", headers=headers)

    return app
