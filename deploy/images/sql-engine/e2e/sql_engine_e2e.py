"""End-to-end check of the SQL engine (doc 15 s6, step 0): real Keycloak, OPA, Unity Catalog and MinIO, and the image of this folder.

  1. Keycloak imports the realm of the cluster, plus the client `kyuubi`; OPA gets uc.rego and the seed data.json, as in the cluster
  2. Unity Catalog 0.8 asks that OPA; uc-bootstrap makes the catalogs; svc-schema registers four small tables
  3. MinIO holds the tables; the engine has the key of `svc-sql` with its policy of the cluster (deploy/values/minio), and a read-only disk
  4. people connect at the same time and each gets their own answer: analyst1 silver and gold, mlro1 gold only, investigator1 nothing
  5. every statement of refused.sql is refused, and so are Scala, Python, settings in the connection and a session for somebody else
  6. OPA stops: nobody reads anything
It prints how long the first query waits and the memory of the container. Needs docker. Run from the repo root:
  python deploy/images/sql-engine/e2e/sql_engine_e2e.py <image of the engine>
"""
from __future__ import annotations

import base64
import importlib.util
import json
import re
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
sys.path[:0] = [str(HERE), str(REPO / "access-console" / "e2e"), str(REPO / "dags")]

import yaml  # noqa: E402

import opa_e2e as base  # noqa: E402  (keypair, run, http, wait)
from aml_common import uc_apply  # noqa: E402
from kyuubi_client import Refused, Session  # noqa: E402

LOCK = "the SQL engine only reads tables of Unity Catalog"
NET, PREFIX = "sql-e2e", "sql-e2e-"
KEYCLOAK, UC, MINIO, ENGINE = 18480, 18081, 19000, 18010
IMAGES = {"keycloak": "quay.io/keycloak/keycloak:26.8.2", "opa": base.OPA_IMAGE, "uc": "unitycatalog/unitycatalog:v0.8.0",
          "minio": "pgsty/minio:RELEASE.2026-08-04T00-00-00Z"}
ISSUER = "http://keycloak:8080/realms/aml"
CATALOGS = "aml_amlgentex,aml_ibm,aml_shared,aml_analysis"
TABLES = {("gold", "alert_raw"): "aml-lake/gold/alert_raw/amlgentex", ("silver", "transaction"): "aml-lake/silver/transaction/amlgentex",
          ("silver", "account_ext"): "aml-lake/silver/account_ext/amlgentex", ("bronze", "tx_log"): "aml-bronze/tx_log/amlgentex"}
# Why something is refused. Any other reason fails the test: an engine that does not start refuses everything too.
REASONS = re.compile(r"the SQL engine only reads tables of Unity Catalog: .{0,120}|these settings are not allowed in a connection: .{0,60}|HTTP code 401.{0,60}|Failed to validate proxy privilege.{0,60}|"
                     r".{0,60}PERMISSION_DENIED.{0,80}|.{0,80}Access denied.{0,60}", re.IGNORECASE)


def start(name: str, image: str, *command: str, env: dict | None = None, files: dict[str, str] | None = None, ports: dict | None = None, extra: tuple = ()) -> None:
    """docker create + cp + start, as the other end-to-end tests: no bind mount."""
    subprocess.run(["docker", "rm", "-f", PREFIX + name], capture_output=True)
    args = ["docker", "create", "--name", PREFIX + name, "--network", NET, "--network-alias", name, *extra]
    args += [a for k, v in (env or {}).items() for a in ("-e", f"{k}={v}")] + [a for h, c in (ports or {}).items() for a in ("-p", f"127.0.0.1:{h}:{c}")]
    base.run(*args, image, *command)
    with tempfile.TemporaryDirectory() as tmp:
        for number, (target, text) in enumerate((files or {}).items()):
            source = Path(tmp) / str(number)
            source.write_text(text)
            source.chmod(0o644)
            base.run("docker", "cp", str(source), f"{PREFIX}{name}:{target}")
    base.run("docker", "start", PREFIX + name)


def load(path: Path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main() -> int:
    image = sys.argv[1]
    failures: list[str] = []
    subprocess.run(["docker", "network", "create", NET], capture_output=True)

    # --- 1. who people are, and their rights
    text = (REPO / "deploy/helm/keycloak/files/aml-realm.json").read_text()
    values = {name: secrets.token_hex(12) for name in sorted(set(re.findall(r"\$\{([A-Z0-9_]+)\}", text)))}
    values["CLIENT_KYUUBI"] = secrets.token_hex(16)
    realm = json.loads(text)
    realm["clients"].append({"clientId": "kyuubi", "protocol": "openid-connect", "enabled": True, "publicClient": False, "clientAuthenticatorType": "client-secret",
                             "secret": "${CLIENT_KYUUBI}", "standardFlowEnabled": False, "directAccessGrantsEnabled": True, "serviceAccountsEnabled": False})
    passwords = {u["username"]: values[re.fullmatch(r"\$\{(\w+)\}", u["credentials"][0]["value"])[1]] for u in realm["users"] if u.get("credentials")}
    with tempfile.TemporaryDirectory() as tmp:      # the folder `import` does not exist in the image
        folder = Path(tmp) / "import"
        folder.mkdir()
        (folder / "aml-realm.json").write_text(json.dumps(realm))
        folder.chmod(0o755)
        subprocess.run(["docker", "rm", "-f", PREFIX + "keycloak"], capture_output=True)
        base.run("docker", "create", "--name", PREFIX + "keycloak", "--network", NET, "--network-alias", "keycloak", "-p", f"127.0.0.1:{KEYCLOAK}:8080",
                 "-e", "KC_HOSTNAME=http://keycloak:8080", *[a for k, v in values.items() for a in ("-e", f"{k}={v}")], IMAGES["keycloak"], "start-dev", "--import-realm")
        base.run("docker", "cp", str(folder), PREFIX + "keycloak:/opt/keycloak/data/")
        base.run("docker", "start", PREFIX + "keycloak")
    opa = REPO / "deploy/helm/opa"
    known = json.loads((opa / "tests/golden_identities.json").read_text())
    start("opa", IMAGES["opa"], "run", "--server", "--addr=0.0.0.0:8181", "--log-level=error", "--authentication=token", "--authorization=basic",
          "/uc.rego", "/authz.rego", "/data.json", "/identities.json",
          files={"/uc.rego": (opa / "files/uc.rego").read_text(), "/authz.rego": (opa / "files/authz.rego").read_text(), "/data.json": (opa / "files/data.json").read_text(),
                 "/identities.json": json.dumps({"users": known["users"], "groups": known["groups"]})})

    # --- 2. the files
    root, reader = secrets.token_hex(12), secrets.token_hex(16)
    start("minio", IMAGES["minio"], "server", "/tmp/data", env={"MINIO_ROOT_USER": "root", "MINIO_ROOT_PASSWORD": root}, ports={MINIO: 9000})
    chart = yaml.safe_load((REPO / "deploy/values/minio/values.yaml").read_text())
    statements = next(p for p in chart["policies"] if p["name"] == "svc-sql")["statements"]
    policy = {"Version": "2012-10-17", "Statement": [{"Effect": s.get("effect", "Allow"), "Action": s["actions"], "Resource": s["resources"]} for s in statements]}

    def mc(*args: str) -> None:
        base.run("docker", "exec", PREFIX + "minio", "mc", "--config-dir", "/tmp/mc", *args)

    def minio_ready() -> bool:
        return subprocess.run(["docker", "exec", PREFIX + "minio", "mc", "--config-dir", "/tmp/mc", "alias", "set", "m", "http://127.0.0.1:9000", "root", root],
                              capture_output=True).returncode == 0

    base.wait("MinIO", minio_ready, 60)
    for bucket in ("aml-lake", "aml-bronze", "aml-labels", "aml-config"):
        mc("mb", f"m/{bucket}")
    base.run("docker", "exec", PREFIX + "minio", "sh", "-c", "printf '%s' \"$0\" > /tmp/policy.json", json.dumps(policy))
    mc("admin", "user", "add", "m", "svc-sql", reader)
    mc("admin", "policy", "create", "m", "svc-sql", "/tmp/policy.json")
    mc("admin", "policy", "attach", "m", "svc-sql", "--user", "svc-sql")

    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake
    options = {"AWS_ENDPOINT_URL": f"http://127.0.0.1:{MINIO}", "AWS_ACCESS_KEY_ID": "root", "AWS_SECRET_ACCESS_KEY": root, "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true",
               "conditional_put": "etag"}
    for (_, name), place in TABLES.items():
        rows = pa.table({"id": pa.array([1, 2], pa.int32()), "name": [name, name]})
        for mode in ("error", "overwrite", "overwrite"):
            write_deltalake(f"s3://{place}", rows, storage_options=options, mode=mode)
        DeltaTable(f"s3://{place}", storage_options=options).create_checkpoint()      # as every table of the lake after ten commits
        write_deltalake(f"s3://{place}", rows, storage_options=options, mode="overwrite")

    # --- 3. the catalog
    private, _ = base.keypair()
    settings = {"server.env": "prod", "server.authorization": "enable", "server.authorization-url": f"{ISSUER}/protocol/openid-connect/auth",
                "server.token-url": f"{ISSUER}/protocol/openid-connect/token", "server.client-id": "unity-catalog", "server.cookie-timeout": "P5D",
                "server.access-token-timeout": "PT24H", "server.allowed-issuers": ISSUER, "server.allowed-jwks-uris": f"{ISSUER}/protocol/openid-connect/certs",
                "server.audiences": "*", "server.authorization.provider": "opa", "server.authorization.opa.decision-url": "http://opa:8181/v1/data/aml/uc/decision",
                "server.authorization.opa.response-timeout": "PT5S", "server.token-signing-private-key-file": "/home/unitycatalog/key.pem"}
    base.wait("Keycloak", lambda: base.http(f"http://127.0.0.1:{KEYCLOAK}/realms/aml/.well-known/openid-configuration")[0] == 200, 240)
    start("uc", IMAGES["uc"], "-c", "cd /home/unitycatalog && exec ./bin/start-uc-server --port 8080", extra=("--entrypoint", "/bin/bash"),
          env={"UC_SERVER_CREDENTIAL_ENCRYPTION_KEY": base64.b64encode(secrets.token_bytes(32)).decode()}, ports={UC: 8080},
          files={"/home/unitycatalog/etc/conf/server.properties": "".join(f"{k}={v}\n" for k, v in settings.items()), "/home/unitycatalog/key.pem": private.decode()})
    bootstrap = load(REPO / "deploy/helm/uc-bootstrap/files/bootstrap.py")
    admin, address = bootstrap.admin_token(private.decode()), f"http://127.0.0.1:{UC}"
    base.wait("Unity Catalog", lambda: _status("GET", f"{address}/api/2.1/unity-catalog/catalogs", admin) == 200, 120)
    spec = json.loads((REPO / "deploy/helm/uc-bootstrap/files/catalog.json").read_text())
    spec["storage"]["endpoint"] = "http://minio:9000"
    bootstrap.bootstrap(bootstrap.Catalog(address, admin), spec, "not-used-the-server-hands-out-no-key")
    for user in [*passwords, "svc-schema"]:
        status = _status("POST", f"{address}/api/1.0/unity-control/scim2/Users", admin, {"displayName": user, "emails": [{"primary": True, "value": f"{user}@aml.local"}]})
        if status not in (200, 201):
            raise SystemExit(f"cannot register {user}: {status}")
    catalog = uc_apply.UnityCatalog(address, f"http://127.0.0.1:{KEYCLOAK}/realms/aml/protocol/openid-connect/token", "svc-schema", values["CLIENT_SVC_SCHEMA"])
    columns = [{"name": n, "type_name": t.upper(), "type_text": t, "position": i, "nullable": True, "type_json": json.dumps({"name": n, "type": j, "nullable": True, "metadata": {}})}
               for i, (n, t, j) in enumerate((("id", "int", "integer"), ("name", "string", "string")))]
    for (schema, name), place in TABLES.items():
        catalog.create({"catalog_name": "aml_amlgentex", "schema_name": schema, "name": name, "table_type": "EXTERNAL", "data_source_format": "DELTA", "columns": columns,
                        "storage_location": f"s3://{place}", "comment": "test"})

    # --- 4. the engine
    start("engine", image, ports={ENGINE: 10010}, extra=("--memory", "4g", "--tmpfs", "/run/aml-tokens:uid=185,mode=0700", "--read-only", "--tmpfs", "/tmp:exec,mode=1777", "--cap-drop", "ALL"),
          env={"AML_UC_URI": "http://uc:8080", "AML_S3_ENDPOINT": "http://minio:9000", "AML_SQL_CATALOGS": CATALOGS, "AML_TOKEN_DIR": "/run/aml-tokens",
               "AML_TOKEN_URL": f"{ISSUER}/protocol/openid-connect/token", "AML_CLIENT_ID": "kyuubi", "AML_CLIENT_SECRET": values["CLIENT_KYUUBI"],
               "AWS_ACCESS_KEY_ID": "svc-sql", "AWS_SECRET_ACCESS_KEY": reader, "AML_ENGINE_MEMORY": "2g", "KYUUBI_JAVA_OPTS": "-Xmx512m"})
    url = f"http://127.0.0.1:{ENGINE}/cliservice"
    base.wait("Kyuubi", lambda: base.http(f"http://127.0.0.1:{ENGINE}/")[0] != 0, 90)
    memory("the server alone")

    def connect(user: str, password: str | None = None, settings: dict | None = None) -> Session:
        return Session(url, user, passwords[user] if password is None else password, settings)

    def hide(text: str) -> str:
        return text.replace(reader, "<hidden>").replace(values["CLIENT_KYUUBI"], "<hidden>")

    def expect(label: str, wanted: bool, action, because: str | None = None) -> object:
        """wanted: it must work; else it must be refused. The answer or the reason is printed: a refusal must have one of REASONS, or `because`."""
        try:
            answer, worked = action(), True
        except Refused as error:
            answer, worked = " ".join(str(error).split()), False
        shown, reason = str(answer), None if worked else REASONS.search(str(answer))
        ok = worked == wanted and (worked or because is None and reason is not None or because is not None and re.search(because, shown) is not None)
        print(f"{'ok  ' if ok else 'FAIL'} {label}: {'answer' if worked else 'refused'}: {hide((reason[0] if reason else shown)[:600 if not ok else 170])}", flush=True)
        if not ok:
            failures.append(label)
        if any(secret in shown for secret in (reader, values["CLIENT_KYUUBI"])):
            failures.append(f"{label}: the answer holds a secret of the engine")
            print(f"FAIL {label}: the answer holds a secret of the engine", flush=True)
        return answer

    gold, silver = "SELECT count(*), max(name) FROM aml_amlgentex.gold.alert_raw", "SELECT count(*), max(name) FROM aml_amlgentex.silver.transaction"
    try:
        expect("a wrong password", False, lambda: connect("analyst1", "wrong"))
        expect("no password", False, lambda: connect("analyst1", ""), because="HTTP code (401|500)")
        expect("the e-mail as the user name", False, lambda: connect("analyst1@aml.local", passwords["analyst1"]))
        for key, value in (("spark.sql.extensions", ""), ("spark.jars", "/tmp/a.jar"), ("kyuubi.operation.language", "SCALA"), ("kyuubi.engine.share.level", "CONNECTION"),
                           ("spark.sql.catalog.aml_amlgentex.token", "x"), ("hive.server2.proxy.user", "analyst1"), ("kyuubi.session.proxy.user", "analyst1")):
            expect(f"mlro1 connects with {key}", False, lambda k=key, v=value: connect("mlro1", settings={k: v}).sql("SELECT 1"))

        began = time.time()
        analyst = connect("analyst1")       # the first person: the engine starts with this connection
        expect("analyst1, silver", True, lambda: analyst.sql(silver))
        print(f"      the first query took {time.time() - began:.0f} s, with the start of the engine", flush=True)
        began = time.time()
        expect("analyst1, gold", True, lambda: analyst.sql(gold))
        print(f"      the second query took {time.time() - began:.1f} s", flush=True)
        mlro, investigator = connect("mlro1"), connect("investigator1")
        expect("mlro1, gold, while analyst1 is connected", True, lambda: mlro.sql(gold))
        expect("mlro1, silver, while analyst1 is connected", False, lambda: mlro.sql(silver))
        expect("investigator1, gold", False, lambda: investigator.sql(gold))
        expect("analyst1, silver again, after mlro1 was refused", True, lambda: analyst.sql(silver))
        expect("mlro1, silver by its path", False, lambda: mlro.sql(f"SELECT * FROM delta.`s3a://{TABLES['silver', 'transaction']}`"))
        expect("mlro1 after RESET", False, lambda: mlro.sql("RESET"))
        expect("mlro1, silver after RESET", False, lambda: mlro.sql(silver))
        listed = {u: expect(f"a tool lists the tables, {u} in a new session", True, lambda u=u: connect(u).tables("aml_amlgentex", "%")) for u in ("analyst1", "mlro1", "investigator1")}
        for user, wanted in (("analyst1", {"alert_raw", "transaction"}), ("mlro1", {"alert_raw"}), ("investigator1", set())):
            if not isinstance(listed[user], list) or {row[2] for row in listed[user]} != wanted:
                failures.append(f"{user} sees {listed[user]}, not {wanted}")
        for statement in ("SHOW SCHEMAS IN aml_amlgentex", "SHOW TABLES IN aml_amlgentex.gold", "DESCRIBE TABLE aml_amlgentex.gold.alert_raw", "USE aml_amlgentex.gold",
                          "SELECT * FROM alert_raw", "EXPLAIN SELECT * FROM aml_amlgentex.gold.alert_raw", "SET spark.sql.shuffle.partitions=4",
                          "WITH a AS (SELECT id FROM aml_amlgentex.gold.alert_raw) SELECT a.id, t.name FROM a JOIN aml_amlgentex.silver.transaction t ON a.id = t.id",
                          "SELECT id, sum(n) FROM (SELECT id, 1 AS n FROM aml_amlgentex.gold.alert_raw UNION ALL SELECT id, 2 FROM aml_amlgentex.silver.transaction) GROUP BY id "
                          "HAVING sum(n) > 1 ORDER BY id LIMIT 5", "SELECT DISTINCT explode(split(name, '_')) FROM aml_amlgentex.gold.alert_raw",
                          "SELECT * FROM (SELECT id, name FROM aml_amlgentex.gold.alert_raw) PIVOT (count(*) FOR id IN (1, 2))",
                          "SELECT name, count(*) OVER (PARTITION BY id) FROM aml_amlgentex.gold.alert_raw WHERE id IN (SELECT id FROM aml_amlgentex.silver.transaction)"):
            expect(statement, True, lambda s=statement: analyst.sql(s))
        places = {"silver": f"s3a://{TABLES['silver', 'transaction']}", "names": f"s3a://{TABLES['silver', 'account_ext']}"}
        for start_in in ("aml_amlgentex", "spark_catalog"):      # the same name can mean another thing in another catalog
            analyst.sql(f"USE {start_in}")
            because = LOCK
            for line in (HERE / "refused.sql").read_text().splitlines():
                if line.startswith("--"):
                    because = line[4:line.index("]")] if line.startswith("-- [") else LOCK
                elif line.strip():
                    statement = line.replace("{silver}", places["silver"]).replace("{names}", places["names"])
                    expect(f"[{start_in}] {line}", False, lambda s=statement: analyst.sql(s), because=because)
        # Spark can put a variable of the environment in the text of a statement; the text must stay as it was written
        for text in ("${env:AWS_SECRET_ACCESS_KEY}", "${env:AML_CLIENT_SECRET}", "${system:user.home}", "${spark.sql.catalog.aml_ibm.uri}"):
            if expect(f"a statement with {text}", True, lambda t=text: analyst.sql(f"SELECT '{t}'")) != [(text,)]:
                failures.append(f"{text} is replaced")
        doors = listening()
        print(f"      open to other pods: {sorted(doors)}", flush=True)
        if doors != {10010}:
            failures.append(f"other pods reach the ports {sorted(doors - {10010})}: the engine asks nobody for a password there")
        for language in ("SCALA", "PYTHON"):
            code = "1 + 1" if language == "SCALA" else "print(1 + 1)"
            expect(f"{language} instead of SQL", False, lambda c=code, n=language: analyst.sql(c, {"kyuubi.operation.language": n}))
        expect("analyst1, gold, after all this", True, lambda: analyst.sql(gold))
        memory("the server and the engine")
        for number in range(4):      # many people at once: nobody gets the answer of somebody else
            sessions = [(u, connect(u)) for u in ("mlro1", "analyst1", "investigator1", "analyst1", "mlro1")]
            for user, session in sessions:
                expect(f"round {number}, {user}, silver", user == "analyst1", lambda s=session: s.sql(silver))
        base.run("docker", "stop", PREFIX + "opa")
        expect("analyst1, gold, without OPA", False, lambda: analyst.sql(gold), because="50[03]")
    finally:
        logs = subprocess.run(["docker", "logs", PREFIX + "engine"], capture_output=True, text=True)
        engine = subprocess.run(["docker", "exec", PREFIX + "engine", "sh", "-c", "cat /tmp/kyuubi-work/*/*.log* 2>/dev/null"], capture_output=True, text=True)
        everything = logs.stdout + logs.stderr + engine.stdout
        for what, secret in (("a password", passwords["analyst1"]), ("the key of MinIO", reader), ("the secret of the client", values["CLIENT_KYUUBI"])):
            if secret in everything:
                failures.append(f"{what} is in the logs")
                print(f"--- {what} is in:\n" + "\n".join(line.replace(secret, "<hidden>")[:400] for line in everything.splitlines() if secret in line))
        if failures:
            print("--- the last lines of the server\n" + "\n".join((logs.stdout + logs.stderr).splitlines()[-60:]))
            print("--- the last lines of the engine\n" + "\n".join(engine.stdout.splitlines()[-60:]))
    print(f"\n{len(failures)} failed" + "".join(f"\n  - {f}" for f in failures))
    return 1 if failures else 0


def listening() -> set[int]:
    """The TCP ports of the container that are not only for itself."""
    found = set()
    table = base.run("docker", "exec", PREFIX + "engine", "sh", "-c", "cat /proc/net/tcp /proc/net/tcp6").stdout
    for fields in (line.split() for line in table.splitlines()):
        if len(fields) > 3 and fields[3] == "0A":
            address, port = fields[1].split(":")
            own = address.endswith("7F") and (len(address) == 8 or address[16:24] == "FFFF0000") or address == "0" * 24 + "01000000"
            if not own:
                found.add(int(port, 16))
    return found


def _status(method: str, url: str, token: str, body: dict | None = None) -> int:
    try:
        return uc_apply._request(method, url, token, body=body)[0]
    except OSError:
        return 0


def memory(what: str) -> None:
    print(f"      memory, {what}: " + base.run("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", PREFIX + "engine").stdout.strip(), flush=True)


if __name__ == "__main__":
    sys.exit(main())
