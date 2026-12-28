"""End-to-end check of phases 2 and 3b (doc 14 s7, s6): the members come from a real Keycloak; an edit reaches OPA.

  1. Keycloak (the image of the chart) imports deploy/helm/keycloak/files/aml-realm.json, placeholders filled at random
  2. the Keycloak chart's provisioner (files/provision_clients.py) makes the client access-console and its read-only roles
  3. the console starts with the seed and the sync: version 1 (users and groups since step C of s16.7), then the first
     snapshot
  4. the bundle carries the realm's users and groups and no role; a real OPA answers every golden question
  5. a new user analyst3 put into grp_analyst gets SELECT on silver from OPA within 90 s, and loses it when taken out
  6. the pages (phase 2b): admin1 signs in through Keycloak's own login form and sees the overview; analyst1 gets 403;
     the access check asks the real OPA
  7. the lookup identity (phase 3c): the provisioner gives the service account of access-console its e-mail, which its
     client-credentials token carries (Unity Catalog maps the token to its user by it)
  8. the editor (phase 3b): admin1 adds SELECT on aml_labels for the service account of svc-eval in a draft, the golden
     questions run with the real opa binary, Apply makes v2 and OPA allows it; a grant to admin1's own group is refused (G3)
  9. the access review (phase 4b): mlro1 signs in and lands on the review (asked of the real Rego), gets 403 on every other
     page, and cannot sign it: without Unity Catalog the tables are a probe, so the report is incomplete
 10. sign out: Keycloak accepts the console's page after the logout (postLogoutRedirectUris of the chart) and ends its
     session, so /ui asks for a new sign-in

Needs docker, the console installed and PG* of a throwaway database. Run from the repo root: python access-console/e2e/keycloak_e2e.py
"""

from __future__ import annotations

import base64
import gzip
import html
import http.cookiejar
import importlib.util
import io
import json
import os
import re
import secrets
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import opa_e2e as base  # same folder: keypair, start_opa, ask, http, wait

REPO = base.REPO
KEYCLOAK_IMAGE = "quay.io/keycloak/keycloak:26.8.2"
KEYCLOAK_PORT = 18480
KC = f"http://127.0.0.1:{KEYCLOAK_PORT}"
REALM_FILE = REPO / "deploy" / "helm" / "keycloak" / "files" / "aml-realm.json"
PROVISIONER = REPO / "deploy" / "helm" / "keycloak" / "files" / "provision_clients.py"
SILVER = {"principal": "analyst3@aml.local", "privilege": "SELECT", "catalog": "aml_ibm", "schema": "silver",
          "table": "transaction", "why": "analyst3 through grp_analyst"}
LABELS = {"principal": "svc-eval@aml.local", "privilege": "SELECT", "catalog": "aml_labels", "schema": "ibm",
          "table": "txn_label", "why": "svc-eval reads the labels (doc 06 P4), added with the editor"}


def load_provisioner():
    spec = importlib.util.spec_from_file_location("provision_clients", PROVISIONER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def start_keycloak(tmp: Path, admin_password: str) -> dict[str, str]:
    """Returns the test values given to the placeholders of the realm file (the users' passwords among them)."""
    realm = REALM_FILE.read_text()
    values = {name: secrets.token_hex(12) for name in sorted(set(re.findall(r"\$\{([A-Z0-9_]+)\}", realm)))}
    env = [arg for name, value in values.items() for arg in ("-e", f"{name}={value}")]
    (tmp / "import").mkdir()
    (tmp / "import" / "aml-realm.json").write_text(realm)
    subprocess.run(["docker", "rm", "-f", "kc-e2e"], capture_output=True)
    base.run("docker", "create", "--name", "kc-e2e", "-p", f"{KEYCLOAK_PORT}:8080",
             "-e", "KC_BOOTSTRAP_ADMIN_USERNAME=admin", "-e", f"KC_BOOTSTRAP_ADMIN_PASSWORD={admin_password}", *env,
             KEYCLOAK_IMAGE, "start-dev", "--import-realm")
    base.run("docker", "cp", f"{tmp / 'import'}/.", "kc-e2e:/opt/keycloak/data/import")
    base.run("docker", "start", "kc-e2e")
    base.wait("Keycloak to import the realm aml",
              lambda: base.http(f"{KC}/realms/aml/.well-known/openid-configuration")[0] == 200, seconds=240)
    return values


class _HttpTestCookies(http.cookiejar.DefaultCookiePolicy):
    """Keycloak marks its login cookies Secure; in this test everything is plain http on 127.0.0.1, where a browser would
    refuse nothing either (the cluster uses https). Without this, http.cookiejar drops them and Keycloak answers 400."""

    def return_ok_secure(self, cookie, request):
        return True


def sign_in(username: str, password: str) -> tuple[int, str, urllib.request.OpenerDirector]:
    """The browser's path: the console's /auth/login, Keycloak's login form, back to the callback, then the page.
    Returns the opener too: it holds the session cookie, for the editor's forms."""
    jar = http.cookiejar.CookieJar(policy=_HttpTestCookies())
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
    form = opener.open(f"http://127.0.0.1:{base.CONSOLE_PORT}/auth/login?next=/ui", timeout=10).read().decode()
    action = html.unescape(re.search(r'action="([^"]+)"', form).group(1))
    data = urllib.parse.urlencode({"username": username, "password": password, "credentialId": ""}).encode()
    return (*browse(opener, action, data), opener)


def browse(opener, url: str, data: bytes | None = None) -> tuple[int, str]:
    try:
        with opener.open(url, data=data, timeout=30) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, f"{error.url} " + error.read().decode()


def submit(opener, path: str, csrf: str, fields: list[tuple[str, str]]) -> tuple[int, str]:
    """A form of the editor, as the browser posts it (repeated keys for the checkboxes)."""
    data = urllib.parse.urlencode([("csrf", csrf), *fields]).encode()
    return browse(opener, f"http://127.0.0.1:{base.CONSOLE_PORT}{path}", data)


def review_flow(opener, page: str, failures: list[str]) -> None:
    """mlro1 is on the access review: it lists C3-C5, the other pages stay closed, and an incomplete report is not signed."""
    if "Access review" not in page or "aml_labels" not in page or "svc-pipeline" not in page:
        failures.append("mlro1 did not land on the access review with its rows")
        return
    csrf = re.search(r'name="csrf" value="([^"]+)"', page).group(1)
    sha = re.search(r'name="report_sha" value="([0-9a-f]{64})"', page).group(1)
    code, refused = submit(opener, "/ui/review/sign", csrf, [("report_sha", sha), ("note", "e2e")])
    if code != 409 or "cannot be signed" not in refused:
        failures.append(f"mlro1 signed an incomplete review (no Unity Catalog): {code}")
    code, _ = browse(opener, f"http://127.0.0.1:{base.CONSOLE_PORT}/ui/policies")
    if code != 403:
        failures.append(f"mlro1 got {code} on the policies instead of 403")
    print(f"access review: mlro1 reads report {sha[:12]}, cannot sign it while incomplete; the policies page answered {code}")


def sign_out_flow(opener, failures: list[str]) -> None:
    """Sign out: Keycloak ends its session and sends the browser back to /ui (it refuses a page not listed for the client:
    "Invalid redirect uri"), and /ui then asks for a new sign-in."""
    code, page = browse(opener, f"http://127.0.0.1:{base.CONSOLE_PORT}/auth/logout")
    if code != 200 or "Invalid redirect uri" in page or 'name="username"' not in page:
        text = re.sub(r"<[^>]+>|\s+", " ", page)[:300]
        failures.append(f"sign out did not come back to a new sign-in: {code} {text}")
        return
    print("sign out: Keycloak ended the session and sent mlro1 back to the console, which asks for a new sign-in")


def opa_binary(tmp: Path) -> str:
    """The opa of the image (the console's image copies the same one): runs the golden questions of a draft (G1)."""
    subprocess.run(["docker", "rm", "-f", "opa-e2e-bin"], capture_output=True)
    base.run("docker", "create", "--name", "opa-e2e-bin", base.OPA_IMAGE)
    base.run("docker", "cp", "opa-e2e-bin:/opa", str(tmp / "opa"))
    subprocess.run(["docker", "rm", "-f", "opa-e2e-bin"], capture_output=True)
    return str(tmp / "opa")


def editor_flow(opener, failures: list[str]) -> None:
    """Phase 3b: admin1 adds what doc 06 P4 says svc-eval needs (SELECT on aml_labels, to its service account), Apply makes
    v2, OPA allows it; a grant to admin1's own group is refused (G3)."""
    code, page = browse(opener, f"http://127.0.0.1:{base.CONSOLE_PORT}/ui/draft")  # its form carries the CSRF token
    csrf = re.search(r'name="csrf" value="([^"]+)"', page).group(1)
    if base.ask(base.OPA_PORTS["after"], LABELS) is not False:
        failures.append("svc-eval reads aml_labels before the change")
    submit(opener, "/ui/draft/open", csrf, [])
    code, page = submit(opener, "/ui/draft/grants", csrf, [("action", "save"), ("users", "service-account-svc-eval"),
                        ("catalogs", "aml_labels"), ("schema", "*"), ("privileges", "SELECT")])
    if code != 200 or "user service-account-svc-eval (1 account(s)) gain SELECT on aml_labels" not in page or "G5" not in page:
        failures.append(f"the draft does not show the change and its G5 warning: {code}")
    golden = re.search(r"(\d+)/(\d+) keep their answer", page)
    if not golden or golden.group(1) != golden.group(2):
        failures.append(f"the golden questions of the draft: {golden.group(0) if golden else 'not run'}")
    shown = re.search(r'name="draft_sha" value="([0-9a-f]+)"', page)  # Apply takes the draft that the page showed
    code, page = submit(opener, "/ui/draft/apply", csrf, [("reason", "doc 06 P4: svc-eval reads the labels"),
                                                          ("confirm_labels", "true"),
                                                          ("draft_sha", shown.group(1) if shown else "")])
    if code != 200 or "v2 applied" not in page:
        text = re.sub(r"<[^>]+>|\s+", " ", page)[:300]
        failures.append(f"Apply did not make v2: {code} {text}")
    took = until("OPA to allow svc-eval on aml_labels", lambda: base.ask(base.OPA_PORTS["after"], LABELS) is True, 60)
    print(f"editor: v2 applied by admin1, OPA allowed svc-eval on aml_labels {took:.0f} s later")

    submit(opener, "/ui/draft/open", csrf, [])
    code, page = submit(opener, "/ui/draft/grants", csrf, [("action", "save"), ("groups", "grp_admin"), ("catalogs", "aml_ibm"),
                                                           ("schema", "gold"), ("privileges", "SELECT")])
    shown = re.search(r'name="draft_sha" value="([0-9a-f]+)"', page)
    code, page = submit(opener, "/ui/draft/apply", csrf, [("reason", "admin1 wants to read gold"),
                                                          ("draft_sha", shown.group(1) if shown else "")])
    if code != 409 or "G3 self-grant" not in page:
        failures.append(f"a self-grant was not refused: {code}")
    submit(opener, "/ui/draft/discard", csrf, [])
    print("editor: a grant to admin1's own group was refused (G3)")


def bundle_data(token: str) -> dict:
    request = urllib.request.Request(f"http://127.0.0.1:{base.CONSOLE_PORT}/bundles/aml-policy.tar.gz",
                                     headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(request, timeout=5) as response:
        with tarfile.open(fileobj=io.BytesIO(gzip.decompress(response.read()))) as tar:
            return json.loads(tar.extractfile("/data.json").read())


def maps_flow(token: str, seed: dict, failures: list[str]) -> None:
    """doc 14 s16.7: the bundle carries every user of the real realm by username (the service accounts too) and every group."""
    data = bundle_data(token)
    users, groups = data.get("users", {}), data.get("groups", {})
    expected = {"admin1": "admin1@aml.local", "mlro1": "mlro1@aml.local",
                "service-account-svc-pipeline": "svc-pipeline@aml.local", "service-account-svc-detect": "svc-detect@aml.local"}
    wrong = {u: users.get(u) for u, e in expected.items() if users.get(u) != e}
    if wrong:
        failures.append(f"the Keycloak users in the bundle are not those of the realm: {wrong}")
    if groups.get("grp_analyst") != ["analyst1", "analyst2"] or groups.get("grp_admin") != ["admin1", "admin2"]:
        failures.append(f"the Keycloak groups in the bundle are not those of the realm: {groups}")
    known = json.loads((base.CHART / "tests" / "golden_identities.json").read_text())["users"]
    machines = {e for u, e in known.items() if u.startswith("service-account-svc-")}
    if not machines <= set(users.values()):
        failures.append(f"service accounts missing from data.users: {sorted(machines - set(users.values()))}")
    print(f"maps: {len(users)} users and {len(groups)} groups of the realm in the bundle, the service accounts included")


def until(what: str, check, seconds: float) -> float:
    start = time.time()
    base.wait(what, check, seconds)
    return time.time() - start


def main() -> int:
    seed = json.loads((base.CHART / "files" / "data.json").read_text())
    golden = json.loads((base.CHART / "tests" / "golden.json").read_text())["golden_questions"]
    tmp = Path(tempfile.mkdtemp(prefix="kc-e2e-"))
    admin_password, client_secret, token = secrets.token_hex(12), secrets.token_hex(16), secrets.token_hex(16)
    private, public = base.keypair()
    for name, value in (("private_key.pem", private), ("token", token.encode()), ("client-secret", client_secret.encode())):
        (tmp / name).write_bytes(value)
    base.prepare(tmp, seed, public, token)
    failures: list[str] = []
    console = None
    try:
        realm_values = start_keycloak(tmp, admin_password)
        prov = load_provisioner()
        kc = prov.Http(KC)
        prov.admin_login(kc, "admin", admin_password, 60)
        console_url = f"http://127.0.0.1:{base.CONSOLE_PORT}"
        values = __import__("yaml").safe_load((REPO / "deploy" / "values" / "keycloak" / "values.yaml").read_text())
        spec = {**values["provisionClients"][0], "redirectUris": [f"{console_url}/auth/callback"],
                "postLogoutRedirectUris": [f"{console_url}/ui"],
                "webOrigins": [console_url]}  # the chart's spec, with the address of this test
        if values["provisionClients"][0].get("postLogoutRedirectUris") != ["https://access.aml.localhost/ui"]:
            failures.append("the chart's access-console client does not list /ui as its page after the logout")
        uuid = prov.ensure_client(kc, spec, client_secret)
        prov.ensure_default_scopes(kc, "aml", uuid, spec["defaultClientScopes"])
        prov.ensure_mappers(kc, "aml", uuid, spec["protocolMappers"])
        prov.ensure_service_account_roles(kc, "aml", uuid, spec["serviceAccountRoles"])
        prov.ensure_service_account_email(kc, "aml", uuid, spec["serviceAccountEmail"])
        # The lookup identity of the Resources page (doc 14 s9): Unity Catalog maps this token to its user by the e-mail.
        issued = json.loads(urllib.request.urlopen(f"{KC}/realms/aml/protocol/openid-connect/token", data=urllib.parse.urlencode({
            "grant_type": "client_credentials", "client_id": "access-console", "client_secret": client_secret}).encode(),
            timeout=10).read())
        claims = json.loads(base64.urlsafe_b64decode(issued["access_token"].split(".")[1] + "=="))
        if claims.get("email") != spec["serviceAccountEmail"]:
            failures.append(f"the service account token of access-console has e-mail {claims.get('email')!r}")
        print(f"lookup identity: the service account token of access-console carries {claims.get('email')}")

        policy_dir = tmp / "policy"   # what the chart mounts at /policy from the ConfigMap opa-policy
        policy_dir.mkdir()
        (policy_dir / "uc.rego").write_text((base.CHART / "files" / "uc.rego").read_text())
        (policy_dir / "bootstrap.json").write_text(json.dumps({k: seed[k] for k in ("bootstrap_admin", "console_lookup", "fixed_denies")}))
        env = {**os.environ, "ACCESS_CONSOLE_SIGNING_KEY_FILE": str(tmp / "private_key.pem"),
               "ACCESS_CONSOLE_OPA_TOKEN_FILE": str(tmp / "token"), "ACCESS_CONSOLE_PORT": str(base.CONSOLE_PORT),
               "ACCESS_CONSOLE_SEED_FILE": str(base.CHART / "files" / "data.json"),
               "ACCESS_CONSOLE_KEYCLOAK_URL": KC, "ACCESS_CONSOLE_KEYCLOAK_SECRET_FILE": str(tmp / "client-secret"),
               "ACCESS_CONSOLE_SYNC_SECONDS": "5",
               "ACCESS_CONSOLE_PUBLIC_URL": console_url, "ACCESS_CONSOLE_OIDC_ISSUER": f"{KC}/realms/aml",
               "ACCESS_CONSOLE_SESSION_KEY_FILE": str(tmp / "token"), "ACCESS_CONSOLE_COOKIE_SECURE": "false",
               "ACCESS_CONSOLE_OPA_URL": f"http://127.0.0.1:{base.OPA_PORTS['after']}",
               "ACCESS_CONSOLE_OPA_BINARY": opa_binary(tmp), "ACCESS_CONSOLE_POLICY_DIR": str(policy_dir),
               "ACCESS_CONSOLE_GOLDEN_DIR": str(base.CHART / "tests")}
        console = subprocess.Popen(["aml-access-console", "serve"], env=env)
        base.wait("the first snapshot", lambda: ".m" in base.http(f"http://127.0.0.1:{base.CONSOLE_PORT}/readyz")[1]
                  .get("revision", ""), seconds=90)
        live = json.loads(base.run("aml-access-console", "live", env=env).stdout)
        print(json.dumps(live))
        # Since step C (doc 14 s16.7) the seed names users and groups: version 1 only, no role sources, no roles served.
        if live["version"] != 1 or live["role_sources"] or live["identity_snapshot"]["flags"]:
            failures.append(f"after the bootstrap: {live}")
        if "roles" in bundle_data(token):
            failures.append("the bundle still serves roles")
        maps_flow(token, seed, failures)

        base.start_opa("after", tmp / "after", ["uc.rego", "authz.rego", "boot.json"], [
            "--config-file=/w/bundle.yaml", "--set-file=keys.console.key=/w/public_key.pem",
            f"--set=services.console.url=http://host.docker.internal:{base.CONSOLE_PORT}",
            "--set=services.console.credentials.bearer.token_path=/w/token", "--set=persistence_directory=/tmp/opa"])
        base.wait("OPA to activate the bundle",
                  lambda: base.http(f"http://127.0.0.1:{base.OPA_PORTS['after']}/health?bundles=true")[0] == 200)
        failures += [f"golden: {q['why']}" for q in golden if base.ask(base.OPA_PORTS["after"], q) != q["allow"]]
        if base.ask(base.OPA_PORTS["after"], SILVER) is not False:
            failures.append("analyst3 has a right before it exists")

        # A new user in Keycloak, then into grp_analyst: OPA must grant within 90 s, and take it back when removed.
        kc.call("POST", "/admin/realms/aml/users", {"username": "analyst3", "email": "analyst3@aml.local",
                                                     "enabled": True, "emailVerified": True})
        user = kc.call("GET", "/admin/realms/aml/users?username=analyst3&exact=true")[0]
        group = [g for g in kc.call("GET", "/admin/realms/aml/groups?search=grp_analyst&exact=true") if g["name"] == "grp_analyst"][0]
        kc.call("PUT", f"/admin/realms/aml/users/{user['id']}/groups/{group['id']}")
        granted = until("OPA to grant analyst3", lambda: base.ask(base.OPA_PORTS["after"], SILVER) is True, 90)
        kc.call("DELETE", f"/admin/realms/aml/users/{user['id']}/groups/{group['id']}")
        joined = until("the bundle to list analyst3 in grp_analyst",
                       lambda: "analyst3" in bundle_data(token).get("groups", {}).get("grp_analyst", []), 30)
        print(f"maps: analyst3 is in data.groups.grp_analyst {joined:.0f} s after the change")
        revoked = until("OPA to take it back", lambda: base.ask(base.OPA_PORTS["after"], SILVER) is False, 90)
        print(f"analyst3: granted {granted:.0f} s after joining grp_analyst, refused {revoked:.0f} s after leaving it")

        code, page, admin1 = sign_in("admin1", realm_values["PW_ADMIN1"])
        if code != 200 or "admin1 (admin)" not in page or ".m" not in page:
            text = re.sub(r"<[^>]+>|\\s+", " ", page)[:600]
            failures.append(f"admin1 could not sign in to the pages: {code} {text}")
        else:
            editor_flow(admin1, failures)
        code, page, mlro1 = sign_in("mlro1", realm_values["PW_MLRO1"])
        if code != 200:
            failures.append(f"mlro1 could not sign in: {code}")
        else:
            review_flow(mlro1, page, failures)
            sign_out_flow(mlro1, failures)
        code, page, _ = sign_in("analyst1", realm_values["PW_ANALYST1"])
        if code != 403 or "No access" not in page:
            failures.append(f"analyst1 got {code} instead of 403")
        print("pages: admin1 signed in through Keycloak's login form; analyst1 got 403")
    finally:
        if console is not None:
            console.terminate()
        for name in ("kc-e2e", "opa-e2e-after"):
            subprocess.run(["docker", "rm", "-f", name], capture_output=True)

    if failures:
        print("FAILED:\n  " + "\n  ".join(failures))
        return 1
    print(f"OK: Keycloak's users and groups in the bundle, no role, {len(golden)} golden questions right, a group change reaches OPA and is undone,"
          " an edit applied in the console reaches OPA, a self-grant is refused, the MLRO reads only the access review")
    return 0


if __name__ == "__main__":
    sys.exit(main())
