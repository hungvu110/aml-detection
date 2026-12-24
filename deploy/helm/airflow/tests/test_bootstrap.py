"""files/bootstrap.py (the PostSync Job of the Airflow wrapper chart) against a Keycloak admin API kept in memory."""

import importlib.util
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[1]
SCRIPT = CHART / "files" / "bootstrap.py"
SECRET = "S" * 32


@pytest.fixture
def boot():
    spec = importlib.util.spec_from_file_location("airflow_bootstrap", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeKeycloak:
    """The parts of /admin/realms/aml that the Job uses, as create-all leaves them (resource Pool, scopes, client roles)."""

    def __init__(self):
        self.clients = {"af": {"id": "af", "clientId": "airflow"}}
        self.secrets, self.mappers, self.service_users = {}, {}, {}
        self.server = {"decisionStrategy": "UNANIMOUS", "policyEnforcementMode": "ENFORCING"}
        self.client_roles = {n: {"id": f"r-{n}", "name": n} for n in ("Admin", "Viewer", "User", "Op")}
        self.groups = {g: {"id": f"g-{g}", "name": g} for g in ("grp_admin", "grp_analyst", "grp_auditor", "grp_investigator")}
        self.group_roles: dict[str, list] = {}
        self.user_roles: dict[str, list] = {}
        self.policies, self.permissions = [], []
        self.resources = [{"_id": "res-pool", "name": "Pool"}, {"_id": "res-poolx", "name": "PoolExtra"}]
        self.scopes = [{"id": f"s-{n}", "name": n} for n in ("GET", "LIST", "PUT", "POST", "DELETE")]
        self.writes = []

    def call(self, method, url, token, form=None, body=None):
        import urllib.parse
        path = url.split("/admin/realms/aml", 1)[-1] if "/admin/" in url else url
        base, _, query = path.partition("?")
        name = dict(urllib.parse.parse_qsl(query))
        if method != "GET":
            self.writes.append((method, base))
        if url.endswith("/realms/master/protocol/openid-connect/token"):
            assert form["client_id"] == "admin-cli" and form["password"] == "admin-password"
            return {"access_token": "t"}
        if base == "/clients" and method == "GET":
            return [dict(c) for c in self.clients.values() if c["clientId"] == name.get("clientId")]
        if base == "/clients" and method == "POST":
            self.clients["dg"] = {**body, "id": "dg"}
            self.secrets["dg"] = body["secret"]
            return None
        parts = base.split("/")[1:]
        if parts[:1] == ["clients"] and len(parts) == 2:
            if method == "GET":
                return dict(self.clients[parts[1]])
            self.secrets[parts[1]] = body["secret"]
            return None
        if parts[2:] == ["client-secret"]:
            return {"value": self.secrets.get(parts[1])}
        if parts[2:] == ["protocol-mappers", "models"]:
            if method == "GET":
                return list(self.mappers.get(parts[1], []))
            self.mappers.setdefault(parts[1], []).append(body)
            return None
        if parts[2:] == ["service-account-user"]:
            return self.service_users.setdefault(parts[1], {"id": f"sa-{parts[1]}"})
        if parts[2:] == ["roles"] and method == "POST":
            self.client_roles[body["name"]] = {"id": f"r-{body['name']}", "name": body["name"]}
            return None
        if parts[2:3] == ["roles"]:
            return self.client_roles.get(urllib.parse.unquote(parts[3]))
        if parts[2:] == ["authz", "resource-server"]:
            if method == "GET":
                return dict(self.server)
            self.server = body
            return None
        if parts[2:4] == ["authz", "resource-server"]:
            kind = parts[4]
            items = {"policy": self.policies, "permission": self.permissions, "resource": self.resources,
                     "scope": self.scopes}[kind]
            if method == "GET":
                return [i for i in items if name["name"] in i["name"]]  # Keycloak matches a part of the name
            items.append({**body, "id": f"{kind}-{len(items)}"})
            return None
        if parts[:1] == ["groups"] and len(parts) == 1:
            return [g for g in self.groups.values() if name["search"] in g["name"]]
        if parts[:1] in (["groups"], ["users"]):
            have = (self.group_roles if parts[0] == "groups" else self.user_roles).setdefault(parts[1], [])
            if method == "GET":
                return list(have)
            have.extend(body)
            return None
        raise AssertionError(f"unexpected {method} {path}")


@pytest.fixture
def kc(boot):
    fake = FakeKeycloak()
    return fake, boot.Keycloak("http://kc:8080", "admin", "admin-password", call=fake.call)


def test_the_resource_server_decides_affirmative_once(boot, kc):
    fake, client = kc
    assert boot.ensure_affirmative(client, "af") == "decision strategy set to AFFIRMATIVE"
    assert fake.server["decisionStrategy"] == "AFFIRMATIVE" and fake.server["policyEnforcementMode"] == "ENFORCING"
    assert boot.ensure_affirmative(client, "af") == "decision strategy AFFIRMATIVE (kept)"


def test_the_groups_get_their_airflow_roles_and_the_others_nothing(boot, kc):
    fake, client = kc
    assert boot.ensure_group_roles(client, "af") == ["grp_admin -> Admin (added)", "grp_analyst -> Viewer (added)",
                                                     "grp_auditor -> Viewer (added)"]
    assert [r["name"] for r in fake.group_roles["g-grp_admin"]] == ["Admin"]
    assert "g-grp_investigator" not in fake.group_roles
    writes = len(fake.writes)
    assert all(line.endswith("(kept)") for line in boot.ensure_group_roles(client, "af"))
    assert len(fake.writes) == writes


def test_the_disk_guard_gets_its_client_one_role_and_only_the_pool(boot, kc):
    fake, client = kc
    done = boot.ensure_disk_guard(client, "af", SECRET)
    assert "client airflow-disk-guard created" in done and fake.secrets["dg"] == SECRET
    guard = fake.clients["dg"]
    assert guard["serviceAccountsEnabled"] and not guard["standardFlowEnabled"] and not guard["publicClient"]
    assert fake.mappers["dg"][0]["config"]["included.client.audience"] == "airflow"
    permission, = fake.permissions
    assert permission["resources"] == ["res-pool"] and permission["scopes"] == ["s-GET", "s-LIST", "s-PUT"]
    assert [r["name"] for r in fake.user_roles["sa-dg"]] == ["DiskGuard"]
    writes = len(fake.writes)
    assert boot.ensure_disk_guard(client, "af", SECRET) == [
        "disk guard: client airflow-disk-guard, role DiskGuard (Pool: GET, LIST, PUT) already in place"]
    assert len(fake.writes) == writes


def test_a_changed_secret_of_the_disk_guard_is_set_again(boot, kc):
    fake, client = kc
    boot.ensure_disk_guard(client, "af", SECRET)
    assert boot.ensure_disk_guard(client, "af", "T" * 32) == ["client airflow-disk-guard: secret set from monitoring/airflow-disk-guard"]
    assert fake.secrets["dg"] == "T" * 32


def test_without_the_entities_of_create_all_the_disk_guard_stops(boot, kc):
    fake, client = kc
    fake.resources = []
    with pytest.raises(boot.BootstrapError, match="create-all did not run"):
        boot.ensure_disk_guard(client, "af", SECRET)


def test_the_pool_is_made_only_when_it_is_missing(boot, monkeypatch):
    state = {"exists": True, "calls": []}

    def fake_run(args, **kwargs):
        state["calls"].append(args)
        return subprocess.CompletedProcess(args, 0 if state["exists"] else 1, "", "")
    monkeypatch.setattr(boot.subprocess, "run", fake_run)
    assert "kept as it is" in boot.ensure_pool() and state["calls"] == [["airflow", "pools", "get", "spark"]]
    state["exists"] = False
    made = []
    assert boot.ensure_pool(runner=lambda args, what: made.append(args)) == "pool spark created with 1 slot"
    assert made == [["airflow", "pools", "set", "spark", "1", "One Spark job at a time (doc 08 s3.2)"]]


def test_a_failed_command_never_shows_the_password(boot, monkeypatch):
    monkeypatch.setattr(boot.subprocess, "run",
                        lambda args, **kw: subprocess.CompletedProcess(args, 1, "", "401 Unauthorized"))
    with pytest.raises(boot.BootstrapError) as raised:
        boot.run(["airflow", "keycloak-auth-manager", "create-all", "--password", "admin-password"], "create-all",
                 secret_args=1)
    assert "admin-password" not in str(raised.value) and "***" in str(raised.value) and "401" in str(raised.value)


class FakeCursor:
    def __init__(self, role_exists):
        self.role_exists, self.statements = role_exists, []

    def execute(self, sql):
        self.statements.append(sql)

    def fetchone(self):
        return (1,) if self.role_exists else None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


@pytest.mark.parametrize("exists", [True, False])
def test_monitoring_may_select_dag_and_dag_run_once_the_role_exists(boot, exists):
    cursor = FakeCursor(exists)
    message = boot.grant_monitoring(lambda: FakeConnection(cursor))
    if exists:
        assert cursor.statements[1:] == ["GRANT USAGE ON SCHEMA public TO monitoring", "GRANT SELECT ON dag, dag_run TO monitoring"]
        assert message == "monitoring may SELECT dag and dag_run"
    else:
        assert len(cursor.statements) == 1 and "skipped" in message


@pytest.fixture(scope="module")
def rendered():
    if not shutil.which("helm"):
        pytest.skip("no helm")
    values = CHART.parents[1] / "values" / "airflow" / "values.yaml"
    done = subprocess.run(["helm", "template", "airflow", str(CHART), "-n", "aml", "-f", str(values)],
                          capture_output=True, text=True, check=True)
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def test_the_job_runs_after_the_sync_with_the_image_and_the_config_of_airflow(rendered):
    job = next(d for d in rendered if d["kind"] == "Job" and d["metadata"]["name"] == "airflow-bootstrap")
    assert job["metadata"]["annotations"]["argocd.argoproj.io/hook"] == "PostSync"
    pod = job["spec"]["template"]["spec"]
    container, = pod["containers"]
    api = next(d for d in rendered if d["kind"] == "Deployment" and d["metadata"]["name"] == "airflow-api-server")
    assert container["image"] == api["spec"]["template"]["spec"]["containers"][0]["image"]
    names = {e["name"] for e in container["env"]}
    assert {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW__KEYCLOAK_AUTH_MANAGER__CLIENT_SECRET", "SSL_CERT_FILE"} <= names
    assert {"config", "bootstrap", "aml-ca"} == {v["name"] for v in pod["volumes"]}
    assert pod["serviceAccountName"] == "airflow-bootstrap"
    by_name = {e["name"]: e for e in container["env"]}
    for name in ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW__CORE__FERNET_KEY", "AIRFLOW__KEYCLOAK_AUTH_MANAGER__CLIENT_SECRET"):
        assert "secretKeyRef" in by_name[name]["valueFrom"] and "value" not in by_name[name]
    assert not re.search(r"password", str(container["env"]), re.I)
