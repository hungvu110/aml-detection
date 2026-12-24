"""files/bootstrap.py (the PostSync Job of deploy/helm/uc-bootstrap) against a Unity Catalog kept in memory, and the rendered Job."""

import importlib.util
import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[1]
SPEC = json.loads((CHART / "files" / "catalog.json").read_text())
STORAGE_SECRET = "minio-secret-value"


@pytest.fixture(scope="module")
def boot():
    spec = importlib.util.spec_from_file_location("uc_bootstrap", CHART / "files" / "bootstrap.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeUc:
    def __init__(self, existing=()):
        self.objects, self.posts = set(existing), []

    def __call__(self, method, url, body):
        path = url.split("/api/2.1/unity-catalog", 1)[1]
        if method == "GET":
            return (200, "{}") if path in self.objects else (404, '{"error_code": "NOT_FOUND"}')
        self.posts.append((path, body))
        key = {"/credentials": f"/credentials/{body['name']}", "/external-locations": f"/external-locations/{body['name']}",
               "/catalogs": f"/catalogs/{body['name']}", "/schemas": f"/schemas/{body.get('catalog_name')}.{body['name']}"}[path]
        self.objects.add(key)
        return 200, "{}"


def test_an_empty_catalog_gets_everything_and_a_second_run_creates_nothing(boot):
    fake = FakeUc()
    done = boot.bootstrap(boot.Catalog("http://uc:8080", "t", call=fake), SPEC, STORAGE_SECRET)
    schemas = sum(len(c["schemas"]) for c in SPEC["catalogs"])
    assert len(fake.posts) == 1 + len(SPEC["storage"]["locations"]) + len(SPEC["catalogs"]) + schemas
    credential = next(body for path, body in fake.posts if path == "/credentials")
    assert credential["s3_compatible_access_key"] == {"access_key_id": "svc-uc", "secret_access_key": STORAGE_SECRET}
    location = next(body for path, body in fake.posts if path == "/external-locations")
    assert location["credential_name"] == "minio-uc" and location["path_style_access"] is True
    assert all(line.startswith("created") for line in done) and not any(STORAGE_SECRET in line for line in done)
    fake.posts.clear()
    again = boot.bootstrap(boot.Catalog("http://uc:8080", "t", call=fake), SPEC, STORAGE_SECRET)
    assert fake.posts == [] and all(line.startswith("exists") for line in again)


def test_an_error_other_than_not_found_stops_and_creates_nothing(boot):
    catalog = boot.Catalog("http://uc:8080", "t", call=lambda method, url, body: (503, "OPA is down"))
    with pytest.raises(boot.UcError, match="cannot read credential minio-uc: 503"):
        boot.bootstrap(catalog, SPEC, STORAGE_SECRET)


def test_the_admin_token_is_the_one_of_uc_admin_token_and_verifies_with_the_key(boot):
    import jwt
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                            serialization.NoEncryption()).decode()
    token = boot.admin_token(pem, now=1798131429)
    assert jwt.get_unverified_header(token) == {"alg": "RS512", "typ": "JWT"}
    claims = jwt.decode(token, key.public_key(), algorithms=["RS512"])
    assert {k: claims[k] for k in ("sub", "iss", "iat", "type")} == {"sub": "admin", "iss": "internal", "iat": 1798131429,
                                                                       "type": "SERVICE"}
    assert claims["jti"] and set(claims) == {"sub", "iss", "iat", "jti", "type"}


def test_without_the_key_or_the_secret_the_job_fails_closed(boot, monkeypatch, capsys):
    monkeypatch.setenv("CATALOG", str(CHART / "files" / "catalog.json"))
    monkeypatch.setenv("UC_URL", "http://uc:8080")
    monkeypatch.delenv("UC_SIGNING_KEY", raising=False)
    monkeypatch.setenv("UC_STORAGE_SECRET", STORAGE_SECRET)
    assert boot.main() == 1 and "empty" in capsys.readouterr().err


@pytest.fixture(scope="module")
def rendered():
    if not shutil.which("helm"):
        pytest.skip("no helm")
    done = subprocess.run(["helm", "template", "uc-bootstrap", str(CHART), "-n", "aml", "--set", "tools.tag=sha-test"],
                          capture_output=True, text=True, check=True)
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def test_the_job_reads_only_its_own_key_of_minio_users_and_needs_no_api(rendered):
    account = next(d for d in rendered if d["kind"] == "ServiceAccount")
    job = next(d for d in rendered if d["kind"] == "Job")
    pod = job["spec"]["template"]["spec"]
    env = {e["name"]: e for e in pod["containers"][0]["env"]}
    minio = env["UC_STORAGE_SECRET"]["valueFrom"]["secretKeyRef"]
    # the admission policy (deploy/k8s/admission-policies/minio-secrets.yaml): the key of minio-users is the ServiceAccount's name
    assert minio == {"name": "minio-users", "key": pod["serviceAccountName"]} == {"name": "minio-users", "key": account["metadata"]["name"]}
    assert account["automountServiceAccountToken"] is False and pod["automountServiceAccountToken"] is False
    assert env["UC_SIGNING_KEY"]["valueFrom"]["secretKeyRef"] == {"name": "unity-catalog-jwt-key", "key": "private_key.pem"}
    assert job["metadata"]["annotations"]["argocd.argoproj.io/hook"] == "PostSync"
    assert not any(d["kind"] in ("Role", "RoleBinding", "ClusterRole") for d in rendered)


def test_without_an_image_tag_no_job_is_rendered():
    if not shutil.which("helm"):
        pytest.skip("no helm")
    done = subprocess.run(["helm", "template", "uc-bootstrap", str(CHART), "-n", "aml"], capture_output=True, text=True,
                          check=True)
    assert "kind: Job" not in done.stdout and "kind: ConfigMap" in done.stdout
