"""Command line of the console (entry point `aml-access-console`).

  serve                 create the tables if needed, then serve HTTP (the container's command)
  migrate               create the tables if needed
  import --actor A --reason R < data.json
                        store a full data.json (deploy/helm/opa/files/data.json) as version 1; refused once a version exists
  live                  the live version: number, author, reason, time, content hash (no content)
  export                the content of the live version as JSON, to compare with a file

Configuration (environment):
  PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD     the database aml_access (libpq variables)
  ACCESS_CONSOLE_SIGNING_KEY_FILE                    PEM private key that signs the bundles
  ACCESS_CONSOLE_OPA_TOKEN_FILE                      the bearer token that OPA sends
  ACCESS_CONSOLE_PORT                                default 8080
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path

from aml_access_console import policy
from aml_access_console.store import Conflict, PostgresStore, Store

DEFAULT_KEY = "/var/run/secrets/access-console/signing/private_key.pem"
DEFAULT_TOKEN = "/var/run/secrets/access-console/opa-token/token"


def import_seed(store: Store, seed: dict, actor: str, reason: str) -> int:
    """Version 1 from a full data.json. Returns the version number; raises Conflict when a version already exists."""
    content = policy.from_seed(seed)
    return store.add_version(content, actor=actor, reason=reason, based_on=None).version


def _serve(store: Store) -> None:
    import uvicorn

    from aml_access_console.app import create_app

    key = Path(os.environ.get("ACCESS_CONSOLE_SIGNING_KEY_FILE", DEFAULT_KEY)).read_bytes()
    token = Path(os.environ.get("ACCESS_CONSOLE_OPA_TOKEN_FILE", DEFAULT_TOKEN)).read_text().strip()
    store.migrate()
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
    sub.add_parser("migrate")
    imp = sub.add_parser("import")
    imp.add_argument("--actor", required=True, help="who imports, recorded in the version")
    imp.add_argument("--reason", required=True, help="why, recorded in the version")
    sub.add_parser("live")
    sub.add_parser("export")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    store = store or PostgresStore()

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
