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
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import threading
from pathlib import Path

from aml_access_console import policy
from aml_access_console.store import Conflict, PostgresStore, Store

DEFAULT_KEY = "/var/run/secrets/access-console/signing/private_key.pem"
DEFAULT_TOKEN = "/var/run/secrets/access-console/opa-token/token"
SEED_ACTOR = "seed"
SEED_REASON = "version 1: import of deploy/helm/opa/files/data.json (ConfigMap opa-policy)"
log = logging.getLogger("aml_access_console")


def import_seed(store: Store, seed: dict, actor: str, reason: str) -> int:
    """Version 1 from a full data.json. Returns the version number; raises Conflict when a version already exists."""
    content = policy.from_seed(seed)
    return store.add_version(content, actor=actor, reason=reason, based_on=None).version


def bootstrap_once(store: Store, seed_file: Path | None) -> bool:
    """Create the tables, then import the seed when no version exists. True when nothing is left to do."""
    store.migrate()
    if store.live() is not None or seed_file is None or not seed_file.is_file():
        return True
    try:
        number = import_seed(store, json.loads(seed_file.read_text()), SEED_ACTOR, SEED_REASON)
        log.info("seed %s imported as version %s", seed_file, number)
    except Conflict:
        log.info("a version appeared meanwhile; the seed is not imported")
    return True


def bootstrap(store: Store, seed_file: Path | None, stop: threading.Event, every: float = 10) -> None:
    """bootstrap_once until it succeeds: the database may not exist yet when the pod starts (its provisioner runs in another app)."""
    while not stop.is_set():
        try:
            if bootstrap_once(store, seed_file):
                return
        except policy.PolicyError:
            log.exception("the seed is not valid; nothing imported")
            return
        except Exception:  # noqa: BLE001 - the database is not there yet: try again
            log.warning("database not ready, retrying in %ss", every, exc_info=True)
        stop.wait(every)


def _serve(store: Store) -> None:
    import uvicorn

    from aml_access_console.app import create_app

    key = Path(os.environ.get("ACCESS_CONSOLE_SIGNING_KEY_FILE", DEFAULT_KEY)).read_bytes()
    token = Path(os.environ.get("ACCESS_CONSOLE_OPA_TOKEN_FILE", DEFAULT_TOKEN)).read_text().strip()
    seed = os.environ.get("ACCESS_CONSOLE_SEED_FILE")
    threading.Thread(target=bootstrap, args=(store, Path(seed) if seed else None, threading.Event()), daemon=True).start()
    app = create_app(store, key, token)
    # No access log: OPA polls every few seconds; the app logs when it builds a new bundle.
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("ACCESS_CONSOLE_PORT", "8080")), access_log=False)


def _print_live(store: Store, command: str) -> int:
    live = store.live()
    if live is None:
        print("no version yet", file=sys.stderr)
        return 1
    if command == "live":
        summary = {
            "version": live.version, "created_at": live.created_at.isoformat(), "created_by": live.created_by,
            "reason": live.reason, "based_on": live.based_on, "content_sha256": live.content_sha256,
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
