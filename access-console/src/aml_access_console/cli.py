"""Command line of the console (entry point `aml-access-console`).

  serve                 serve HTTP (the container's command). In the background, until it succeeds: create the tables, and
                        when there is no version yet and ACCESS_CONSOLE_SEED_FILE exists, store that data.json as version 1
  init-secrets          fill the missing keys of the console's Secrets (the Argo CD hook Job; see secrets_init.py)
  migrate               create the tables if needed
  import --actor A --reason R < data.json
                        store a full data.json as version 1; refused once a version exists
  live                  the live version: number, author, reason, time, content hash (no content)
  export                the content of the live version as JSON, to compare with a file

Configuration (environment):
  PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD     the database aml_access (libpq variables)
  ACCESS_CONSOLE_SIGNING_KEY_FILE                    PEM private key that signs the bundles
  ACCESS_CONSOLE_OPA_TOKEN_FILE                      the bearer token that OPA sends
  ACCESS_CONSOLE_PORT                                default 8080
  ACCESS_CONSOLE_SEED_FILE                           data.json of the ConfigMap opa-policy (version 1 only)
  ACCESS_CONSOLE_KEYCLOAK_URL                        turns the Keycloak sync on (doc 14 s7): http://keycloak.platform.svc:8080
  ACCESS_CONSOLE_KEYCLOAK_REALM                      default aml
  ACCESS_CONSOLE_KEYCLOAK_CLIENT_ID                  default access-console
  ACCESS_CONSOLE_KEYCLOAK_SECRET_FILE                the client secret
  ACCESS_CONSOLE_SYNC_SECONDS                        default 60
  ACCESS_CONSOLE_PUBLIC_URL                          turns the pages on (doc 14 s9): https://access.aml.localhost
  ACCESS_CONSOLE_OIDC_ISSUER                         https://keycloak.platform.localhost/realms/aml (as in the tokens)
  ACCESS_CONSOLE_SESSION_KEY_FILE                    the key that signs the session cookie
  ACCESS_CONSOLE_COOKIE_SECURE                       default true (false only for a local http test)
  ACCESS_CONSOLE_OPA_URL                             the OPA that the access check asks: http://opa.aml.svc:8181
  ACCESS_CONSOLE_OPA_BINARY                          the opa that runs the golden questions of a draft (G1): /usr/local/bin/opa
  ACCESS_CONSOLE_POLICY_DIR                          uc.rego and bootstrap.json of the ConfigMap opa-policy: /policy
  ACCESS_CONSOLE_GOLDEN_DIR                          golden.json and golden_test.rego (in the image): /app/golden
  ACCESS_CONSOLE_UC_URL                              Unity Catalog, read by the Resources page as the lookup identity:
                                                     http://unitycatalog-server.aml.svc.cluster.local:8080
  ACCESS_CONSOLE_AUDIT_URL                           turns on the hourly copy to aml-audit (audit_export.py):
                                                     http://minio.aml.svc:9000
  ACCESS_CONSOLE_AUDIT_BUCKET, _PREFIX               default aml-audit and access-console
  ACCESS_CONSOLE_AUDIT_ACCESS_KEY, _SECRET_KEY       the console's MinIO user (its secret: Secret minio-users,
                                                     key access-console)
  ACCESS_CONSOLE_AUDIT_SECONDS                       default 3600
  ACCESS_CONSOLE_MLFLOW_URL                          turns on the page Model approval (doc 07): http://mlflow.aml.svc.cluster.local:5000. It reads as the service
                                                     account of the client above, and writes the conclusions with the MinIO user above
  ACCESS_CONSOLE_MODEL_GOV_HOST, _DATABASE, _USER    Postgres: aml_ops, as model_validator
  ACCESS_CONSOLE_MODEL_GOV_PASSWORD_FILE             its login, read at every use: a key made later needs no restart
  ACCESS_CONSOLE_EVIDENCE_BUCKET                     default aml-evidence
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import threading
from pathlib import Path

from aml_access_console import subjects, policy
from aml_access_console.store import Conflict, PostgresStore, Store

DEFAULT_KEY = "/var/run/secrets/access-console/signing/private_key.pem"
DEFAULT_TOKEN = "/var/run/secrets/access-console/opa-token/token"
DEFAULT_MODEL_GOV = "/var/run/secrets/access-console/model-gov/password"
SEED_ACTOR = "seed"
SEED_REASON = "version 1: import of deploy/helm/opa/files/data.json (ConfigMap opa-policy)"
SOURCES_REASON = "role sources by the convention of the realm aml: role X is group grp_X, svc-X is client svc-X (doc 14 s7)"
log = logging.getLogger("aml_access_console")


def import_seed(store: Store, seed: dict, actor: str, reason: str) -> int:
    """Version 1 from a full data.json. Returns the version number; raises Conflict when a version already exists."""
    content = policy.from_seed(seed)
    return store.add_version(content, actor=actor, reason=reason, based_on=None).version


def bootstrap_once(store: Store, seed_file: Path | None, with_sources: bool = False) -> bool:
    """Create the tables, import the seed when no version exists, and with the sync add role_sources by convention to a live
    version that has none (one new version, based on it). True when nothing is left to do."""
    store.migrate()
    if store.live() is None and seed_file is not None and seed_file.is_file():
        try:
            number = import_seed(store, json.loads(seed_file.read_text()), SEED_ACTOR, SEED_REASON)
            log.info("seed %s imported as version %s", seed_file, number)
        except Conflict:
            log.info("a version appeared meanwhile; the seed is not imported")
    live = store.live()
    if with_sources and live is not None and live.content.role_sources is None and live.content.roles:
        content = live.content.with_role_sources(policy.default_role_sources(live.content.roles))
        try:
            number = store.add_version(content, SEED_ACTOR, SOURCES_REASON, based_on=live.version).version
            log.info("role sources added as version %s", number)
        except Conflict:
            log.info("a version appeared meanwhile; role sources not added")
    return True


def bootstrap(store: Store, seed_file: Path | None, stop: threading.Event, every: float = 10,
              with_sources: bool = False, then=None) -> None:
    """bootstrap_once until it succeeds (the database may not exist yet when the pod starts: its provisioner runs in another
    app), then `then()`: the Keycloak sync starts only once the tables and the role sources are there."""
    while not stop.is_set():
        try:
            if bootstrap_once(store, seed_file, with_sources):
                if then is not None:
                    then()
                return
        except policy.PolicyError:
            log.exception("the seed is not valid; nothing imported")
            return
        except Exception:  # noqa: BLE001 - the database is not there yet: try again
            log.warning("database not ready, retrying in %ss", every, exc_info=True)
        stop.wait(every)


def _ask_opa(opa_url: str):
    import urllib.request

    def ask(principal: str, privilege: str, resource: dict) -> bool | None:
        body = {"input": {"principal": {"id": "access-check", "email": principal}, "privilege": privilege,
                          "resource": resource}}
        request = urllib.request.Request(f"{opa_url.rstrip('/')}/v1/data/aml/uc/decision", data=json.dumps(body).encode(),
                                         headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return json.loads(response.read()).get("result", {}).get("allow")
        except OSError:
            log.exception("access check: OPA did not answer")
            return None
    return ask


def _model_approval(token_url: str, client_id: str, client_secret: str):
    """The page Model approval (doc 07), when ACCESS_CONSOLE_MLFLOW_URL is set."""
    address = os.environ.get("ACCESS_CONSOLE_MLFLOW_URL")
    if not address:
        return None
    from aml_access_console import audit_export, models
    from aml_access_console.web.resources import CatalogUnavailable, _call

    def token() -> str:
        try:
            answer = _call("POST", token_url, form={"grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret})
        except CatalogUnavailable as error:
            raise models.ApprovalError(f"Keycloak gave the console no token: {error}") from None
        return answer["access_token"]

    writer = audit_export.MinioWriter(os.environ.get("ACCESS_CONSOLE_AUDIT_URL", "http://minio.aml.svc:9000"), os.environ.get("ACCESS_CONSOLE_EVIDENCE_BUCKET", "aml-evidence"),
                                      os.environ.get("ACCESS_CONSOLE_AUDIT_ACCESS_KEY", "access-console"), os.environ.get("ACCESS_CONSOLE_AUDIT_SECRET_KEY", ""), answer_within=10)
    return models.ModelApproval(
        models.Approvals(host=os.environ["ACCESS_CONSOLE_MODEL_GOV_HOST"], port=os.environ.get("PGPORT", "5432"), dbname=os.environ.get("ACCESS_CONSOLE_MODEL_GOV_DATABASE", "aml_ops"),
                         user=os.environ.get("ACCESS_CONSOLE_MODEL_GOV_USER", "model_validator"), password_file=os.environ.get("ACCESS_CONSOLE_MODEL_GOV_PASSWORD_FILE", DEFAULT_MODEL_GOV)),
        models.Submissions(address, token), models.Evidence(writer))


def _ui_settings():
    public = os.environ.get("ACCESS_CONSOLE_PUBLIC_URL")
    if not public:
        return None
    from aml_access_console.web.checks import OpaGolden
    from aml_access_console.web.lockout import MachineLockout
    from aml_access_console.web.oidc import Oidc, OidcConfig
    from aml_access_console.web.resources import OpaMatrix, TreeCache, UnityCatalogReader
    from aml_access_console.web.review import OpaReview
    from aml_access_console.web.ui import UiSettings

    public = public.rstrip("/")
    keycloak, realm = os.environ["ACCESS_CONSOLE_KEYCLOAK_URL"], os.environ.get("ACCESS_CONSOLE_KEYCLOAK_REALM", "aml")
    client_id = os.environ.get("ACCESS_CONSOLE_KEYCLOAK_CLIENT_ID", "access-console")
    client_secret = Path(os.environ["ACCESS_CONSOLE_KEYCLOAK_SECRET_FILE"]).read_text().strip()
    config = OidcConfig(
        issuer=os.environ["ACCESS_CONSOLE_OIDC_ISSUER"].rstrip("/"), internal_url=keycloak, realm=realm,
        client_id=client_id, client_secret=client_secret,
        redirect_uri=f"{public}/auth/callback", after_logout=f"{public}/ui")
    opa = os.environ.get("ACCESS_CONSOLE_OPA_BINARY", "/usr/local/bin/opa")
    policy_dir = Path(os.environ.get("ACCESS_CONSOLE_POLICY_DIR", "/policy"))
    uc_url = os.environ.get("ACCESS_CONSOLE_UC_URL")
    token_url = f"{keycloak.rstrip('/')}/realms/{realm}/protocol/openid-connect/token"
    # The Resources page reads Unity Catalog as the service account of this same client: the lookup identity (doc 14 s9).
    reader = UnityCatalogReader(uc_url, token_url, client_id, client_secret) if uc_url else None
    return UiSettings(oidc=Oidc(config),
                      session_key=Path(os.environ["ACCESS_CONSOLE_SESSION_KEY_FILE"]).read_text().strip(),
                      cookie_secure=os.environ.get("ACCESS_CONSOLE_COOKIE_SECURE", "true").lower() != "false",
                      ask_opa=_ask_opa(os.environ.get("ACCESS_CONSOLE_OPA_URL", "http://opa.aml.svc:8181")),
                      golden=OpaGolden(opa, policy_dir, Path(os.environ.get("ACCESS_CONSOLE_GOLDEN_DIR", "/app/golden"))),
                      tree=TreeCache(reader), matrix=OpaMatrix(opa, policy_dir), policy_dir=policy_dir,
                      lockout=MachineLockout(opa, policy_dir), review=OpaReview(opa, policy_dir),
                      models=_model_approval(token_url, client_id, client_secret))


def _archive(store: Store):
    """The hourly copy to aml-audit, when ACCESS_CONSOLE_AUDIT_URL is set: (its status, a function that starts it)."""
    url = os.environ.get("ACCESS_CONSOLE_AUDIT_URL")
    if not url:
        return None, None
    from aml_access_console import audit_export

    # The secret comes from an optional secretKeyRef: while platform-secrets has not made the key yet it is empty, the copy
    # fails (counted, AccessConsoleAuditExportStale) and the console serves OPA as before.
    secret = os.environ.get("ACCESS_CONSOLE_AUDIT_SECRET_KEY", "")
    if not secret:
        log.error("aml-audit: no secret key for the MinIO user (key access-console of Secret minio-users); the copy will fail")
    writer = audit_export.MinioWriter(url, os.environ.get("ACCESS_CONSOLE_AUDIT_BUCKET", "aml-audit"),
                                      os.environ.get("ACCESS_CONSOLE_AUDIT_ACCESS_KEY", "access-console"), secret)
    exporter = audit_export.Exporter(store, writer, os.environ.get("ACCESS_CONSOLE_AUDIT_PREFIX", "access-console"))
    every = float(os.environ.get("ACCESS_CONSOLE_AUDIT_SECONDS", "3600"))

    def start() -> None:
        threading.Thread(target=exporter.run, args=(threading.Event(), every), daemon=True).start()
    return exporter.status, start


def _serve(store: Store) -> None:
    import uvicorn

    from aml_access_console.app import create_app

    key = Path(os.environ.get("ACCESS_CONSOLE_SIGNING_KEY_FILE", DEFAULT_KEY)).read_bytes()
    token = Path(os.environ.get("ACCESS_CONSOLE_OPA_TOKEN_FILE", DEFAULT_TOKEN)).read_text().strip()
    seed = os.environ.get("ACCESS_CONSOLE_SEED_FILE")
    keycloak_url = os.environ.get("ACCESS_CONSOLE_KEYCLOAK_URL")
    status, start_sync = None, None
    if keycloak_url:
        from aml_access_console import sync
        from aml_access_console.keycloak import KeycloakDirectory

        directory = KeycloakDirectory(
            keycloak_url, os.environ.get("ACCESS_CONSOLE_KEYCLOAK_REALM", "aml"),
            os.environ.get("ACCESS_CONSOLE_KEYCLOAK_CLIENT_ID", "access-console"),
            Path(os.environ["ACCESS_CONSOLE_KEYCLOAK_SECRET_FILE"]).read_text().strip())
        status = sync.SyncStatus()
        every = float(os.environ.get("ACCESS_CONSOLE_SYNC_SECONDS", "60"))

        from aml_access_console.web.resources import read_fixed_denies
        fixed = read_fixed_denies(Path(os.environ.get("ACCESS_CONSOLE_POLICY_DIR", "/policy")))   # the denies of Git

        def start_sync() -> None:
            threading.Thread(target=sync.run, args=(store, directory, status, threading.Event(), every, fixed),
                             daemon=True).start()

    archive, start_archive = _archive(store)

    def then() -> None:
        if start_sync is not None:
            start_sync()
        if start_archive is not None:
            start_archive()

    threading.Thread(target=bootstrap, daemon=True, args=(store, Path(seed) if seed else None, threading.Event()),
                     kwargs={"with_sources": bool(keycloak_url), "then": then}).start()
    app = create_app(store, key, token, sync_status=status, ui=_ui_settings(), archive=archive)
    # No access log: OPA polls every few seconds; the app logs when it builds a new bundle.
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("ACCESS_CONSOLE_PORT", "8080")), access_log=False)


def _print_live(store: Store, command: str) -> int:
    live = store.live()
    if live is None:
        print("no version yet", file=sys.stderr)
        return 1
    if command == "live":
        snapshot = store.latest_snapshot()
        summary = {
            "version": live.version, "created_at": live.created_at.isoformat(), "created_by": live.created_by,
            "reason": live.reason, "based_on": live.based_on, "content_sha256": live.content_sha256,
            "role_sources": live.content.role_sources is not None,
            # Step C of doc 14 s16.7: OPA reads users and groups only; this must be 0 and the maps must be there.
            "role_entries": subjects.role_entries(live.content),
            "identity_snapshot": None if snapshot is None else {
                "seq": snapshot.seq, "at": snapshot.at.isoformat(), "flags": snapshot.flags,
                "users": len((snapshot.directory or {}).get("users", {})),
                "groups": len((snapshot.directory or {}).get("groups", {}))},
        }
        print(json.dumps(summary, indent=2))
    else:
        print(json.dumps(live.content.to_data(), indent=2, sort_keys=True))
    return 0


def _import(store: Store, actor: str, reason: str) -> int:
    store.migrate()
    try:
        number = import_seed(store, json.load(sys.stdin), actor, reason)
    except Conflict:
        print("a version already exists: import only makes version 1", file=sys.stderr)
        return 1
    except (policy.PolicyError, json.JSONDecodeError) as error:
        print(f"the seed is not valid: {error}", file=sys.stderr)
        return 1
    print(f"imported as version {number} (content sha256 {store.live().content_sha256})")
    return 0


def main(argv: list[str] | None = None, store: Store | None = None) -> int:
    parser = argparse.ArgumentParser(prog="aml-access-console")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("serve")
    init = sub.add_parser("init-secrets")
    init.add_argument("--namespace", required=True)
    sub.add_parser("migrate")
    imp = sub.add_parser("import")
    imp.add_argument("--actor", required=True, help="who imports, recorded in the version")
    imp.add_argument("--reason", required=True, help="why, recorded in the version")
    sub.add_parser("live")
    sub.add_parser("export")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    store = store or PostgresStore()

    if args.command == "init-secrets":
        from aml_access_console import secrets_init

        changed = secrets_init.ensure(secrets_init.InClusterApi(), args.namespace)
        print("filled: " + ", ".join(changed) if changed else "every key was already there")
        return 0
    if args.command == "serve":
        _serve(store)
        return 0
    if args.command == "migrate":
        store.migrate()
        print("tables ready")
        return 0
    if args.command == "import":
        return _import(store, args.actor, args.reason)
    return _print_live(store, args.command)


def run() -> None:
    sys.exit(main())
