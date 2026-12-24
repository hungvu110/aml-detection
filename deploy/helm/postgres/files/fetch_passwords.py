"""Init container of the provisioner Job: read each database's password from its Secret, in the namespace of the application
that owns it (the application's chart grants this ServiceAccount `get` on that one Secret), and write it for psql.

PROVISION (JSON, from values `provision`): [{"name": "aml_access", "connectionLimit": 5,
  "password": {"namespace": "aml", "secret": "access-console-db", "key": "password"}}]
Writes WORK/<name>.password, WORK/<name>.limit and WORK/names. Waits up to WAIT_SECONDS for a password that is not there yet
(the application's own sync fills it). Never prints a password. Standard library only (python:3.12-alpine).
"""
import base64
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

SA = Path("/var/run/secrets/kubernetes.io/serviceaccount")
NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
PASSWORD = re.compile(r"^[A-Za-z0-9]{16,}$")


def secret_key(base: str, token: str, tls: ssl.SSLContext, ref: dict) -> str | None:
    url = f"{base}/api/v1/namespaces/{ref['namespace']}/secrets/{ref['secret']}"
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(request, context=tls, timeout=10) as response:
            value = (json.loads(response.read()).get("data") or {}).get(ref["key"])
    except urllib.error.HTTPError as error:
        if error.code in (403, 404):  # the application's chart has not made the Secret or its RoleBinding yet
            return None
        raise
    return base64.b64decode(value).decode() if value else None


def main() -> int:
    entries = json.loads(os.environ["PROVISION"])
    work = Path(os.environ.get("WORK", "/work"))
    wait = int(os.environ.get("WAIT_SECONDS", "600"))
    base = f"https://{os.environ['KUBERNETES_SERVICE_HOST']}:{os.environ['KUBERNETES_SERVICE_PORT']}"
    token = (SA / "token").read_text().strip()
    tls = ssl.create_default_context(cafile=str(SA / "ca.crt"))
    names = []
    for entry in entries:
        name, limit = entry["name"], int(entry.get("connectionLimit", 5))
        if not NAME.match(name):
            print(f"{name!r} is not a valid database name", file=sys.stderr)
            return 1
        deadline = time.time() + wait
        while (password := secret_key(base, token, tls, entry["password"])) is None:
            if time.time() > deadline:
                print(f"no password for {name} in {entry['password']['namespace']}/{entry['password']['secret']}", file=sys.stderr)
                return 1
            print(f"waiting for the password of {name}", flush=True)
            time.sleep(10)
        if not PASSWORD.match(password):
            print(f"the password of {name} must be at least 16 letters and digits", file=sys.stderr)
            return 1
        (work / f"{name}.password").write_text(password)
        (work / f"{name}.limit").write_text(str(limit))
        names.append(name)
    (work / "names").write_text("\n".join(names) + "\n")
    print(f"passwords ready for: {', '.join(names) or 'nothing'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
