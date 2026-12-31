"""End-to-end check of the SQL engine (doc 15 s6, step 0): real Keycloak, OPA, Unity Catalog and MinIO, and the image of this folder.

  1. Keycloak imports the realm of the cluster, plus the client `kyuubi`; OPA gets uc.rego and the seed data.json, as in the cluster
  2. Unity Catalog 0.8 asks that OPA; uc-bootstrap makes the catalogs; svc-schema registers four small tables
  3. MinIO holds the tables; the engine has the key of `svc-sql` with its policy of the cluster (deploy/values/minio)
  4. a small Kubernetes (kind) runs the engine with the charts and the admission policies of the cluster: the server, then a driver and an executor
  5. people connect at the same time and each gets their own answer: analyst1 silver and gold, mlro1 gold only, investigator1 nothing
  6. every statement of refused.sql is refused, and so are Scala, Python, settings in the connection and a session for somebody else
  7. another pod cannot offer itself as the engine, nor use the engine without the server; no secret and no token is in a log, a pod or a ConfigMap
  8. OPA stops: nobody reads anything. The driver dies: the server stays, and the next person gets a new engine. Nobody is left: the engine goes away
It prints how long the first query waits and the memory of the pods. Needs docker, kind, kubectl, helm and sudo (a route to the pods). Run from the repo root:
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
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
sys.path[:0] = [str(HERE), str(REPO / "access-console" / "e2e"), str(REPO / "dags")]

import yaml  # noqa: E402

import cluster  # noqa: E402
import opa_e2e as base  # noqa: E402  (keypair, run, http, wait)
from aml_common import uc_apply  # noqa: E402
from kyuubi_client import Refused, Session  # noqa: E402

LOCK = "the SQL engine only reads tables of Unity Catalog"
NET, PREFIX = "sql-e2e", "sql-e2e-"
KEYCLOAK, UC, MINIO = 18480, 18081, 19000
IMAGES = {"keycloak": "quay.io/keycloak/keycloak:26.8.2", "opa": base.OPA_IMAGE, "uc": "unitycatalog/unitycatalog:v0.8.0",
          "minio": "pgsty/minio:RELEASE.2026-08-04T00-00-00Z"}
ISSUER = "http://keycloak:8080/realms/aml"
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
    cluster.create(NET, image)
    keys = {k: secrets.token_hex(16) for k in ("seal", "internal", "zookeeper", "spark")}
    hidden = {"the key of MinIO": reader, "the secret of the client": values["CLIENT_KYUUBI"], **{f"the shared key {k}": v for k, v in keys.items()},
              **{f"the password of {u}": passwords[u] for u in ("analyst1", "mlro1", "investigator1")}}
    cluster.kubectl("create", "namespace", cluster.NAMESPACE)
    cluster.secret("minio-users", {"svc-sql": reader, "svc-pipeline": secrets.token_hex(16)})
    cluster.secret("sql-engine-oidc", {"client-secret": values["CLIENT_KYUUBI"]})
    cluster.secret("sql-engine-internal", keys)
    place = {name: cluster.address(PREFIX + name, NET) for name in ("keycloak", "uc", "minio")}
    cluster.install(image, {"unityCatalogUri": f"http://{place['uc']}:8080", "minio.endpoint": f"http://{place['minio']}:9000", "engine.idle": "PT1M",
                            "keycloak.tokenUrl": f"http://{place['keycloak']}:8080/realms/aml/protocol/openid-connect/token"})
    gate = cluster.server()["status"]["podIP"]
    url = f"http://{gate}:10010/cliservice"
    base.wait("Kyuubi", lambda: base.http(f"http://{gate}:10010/")[0] != 0, 90)
    cluster.memory("nobody is connected")

    opened: list[Session] = []

    def connect(user: str, password: str | None = None, settings: dict | None = None) -> Session:
        opened.append(Session(url, user, passwords[user] if password is None else password, settings))
        return opened[-1]

    def hide(text: str) -> str:
        for value in hidden.values():
            text = text.replace(value, "<hidden>")
        return text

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
        if any(value in shown for value in hidden.values()):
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
        strangers(failures, expect, analyst)
        for language in ("SCALA", "PYTHON"):
            code = "1 + 1" if language == "SCALA" else "print(1 + 1)"
            expect(f"{language} instead of SQL", False, lambda c=code, n=language: analyst.sql(c, {"kyuubi.operation.language": n}))
        expect("analyst1, gold, after all this", True, lambda: analyst.sql(gold))
        cluster.memory("after about 120 statements")
        for number in range(4):      # many people at once: nobody gets the answer of somebody else
            sessions = [(u, connect(u)) for u in ("mlro1", "analyst1", "investigator1", "analyst1", "mlro1")]
            for user, session in sessions:
                expect(f"round {number}, {user}, silver", user == "analyst1", lambda s=session: s.sql(silver))
        for what, text in cluster.everything().items():
            for name, value in hidden.items():
                if value in text:
                    failures.append(f"{name} is in {what}")
            if "_SPARK_AUTH_SECRET" in text:
                failures.append(f"the key between the pods of Spark is in {what}")
            if cluster.tokens(text):
                failures.append(f"a token is in {what}")
        first = cluster.driver()["metadata"]["name"]      # cannot be None: the round above had its answers from it
        cluster.kubectl("delete", "pod", "-n", cluster.NAMESPACE, first, "--grace-period=0", "--force")      # as when a query takes all of its memory
        began, before = time.time(), len(failures)
        expect("mlro1, gold, with a new engine after the driver died", True, lambda: connect("mlro1").sql(gold))
        print(f"      it took {time.time() - began:.0f} s", flush=True)
        if len(failures) > before:
            print("--- what the threads of the server are doing\n" + hide(cluster.threads(cluster.server())), flush=True)
        second = cluster.driver()
        if second is None or second["metadata"]["name"] == first:
            failures.append("no new driver after the first one died")
        if cluster.server()["status"]["containerStatuses"][0]["restartCount"]:
            failures.append("the server did not outlive the driver")
        base.run("docker", "stop", PREFIX + "opa")
        expect("analyst1, gold, without OPA", False, lambda: connect("analyst1").sql(gold), because="50[03]")
        for session in opened:
            session.close()
        if not cluster.wait_for("the pods of the engine to go away", lambda: not cluster.pods("spark-role in (driver,executor)"), 240):
            failures.append("the engine stays when nobody is connected")
        if not cluster.wait_for("the stopped pods and their ConfigMaps to be deleted", lambda: not cluster.left_over(), 240):
            failures.append(f"these stay after the engine: {cluster.left_over()}")
        cluster.memory("nobody is connected any more")
    finally:
        if failures:
            for what, text in cluster.everything().items():
                if what.startswith("the log") or "start" in what:
                    print(f"--- {what}, its last lines\n" + hide("\n".join(text.splitlines()[-50:])))
            print(cluster.kubectl("get", "pods,services,configmaps", "-n", cluster.NAMESPACE, check=False))
            print(cluster.kubectl("get", "events", "-n", cluster.NAMESPACE, "--sort-by=.lastTimestamp", check=False)[-3000:])
    print(f"\n{len(failures)} failed" + "".join(f"\n  - {f}" for f in failures))
    return 1 if failures else 0


def strangers(failures: list[str], expect, analyst: Session) -> None:
    """What a pod that is neither the server nor the engine can do on their ports."""
    from kazoo.client import KazooClient
    from kazoo.exceptions import NoAuthError
    from pyhive import hive

    server, driver = cluster.server(), cluster.driver()
    print(f"      open to other pods: server {sorted(cluster.listening(server))}, driver {sorted(cluster.listening(driver))}", flush=True)
    if cluster.listening(server) != {10010, 2181}:
        failures.append("the server listens on other ports than those of people and of the list of the engines")
    zookeeper = KazooClient(f"{server['status']['podIP']}:2181")
    zookeeper.start(timeout=20)
    spaces = [f"/{top}" for top in zookeeper.get_children("/") if top != "zookeeper"]
    engines = [f"{path}/{node}" for path in walk(zookeeper, spaces) for node in zookeeper.get_children(path) if "serverUri" in node or "serviceUri" in node]
    print(f"      the list of the engines: {engines}", flush=True)
    if not engines:
        failures.append("the test found no engine in the list")
    engine_port = int(re.search(r"serverUri=[\d.]+:(\d+)", " ".join(engines))[1]) if engines else 0
    if not any("_lock" in space for space in spaces):
        failures.append("the test found no lock of the engines")
    for path in ["/", *walk(zookeeper, ["/zookeeper", *spaces])]:
        for what, action in (("add to", lambda p=path: zookeeper.create(f"{p.rstrip('/')}/stranger", b"x")), ("change", lambda p=path: zookeeper.set(p, b"x"))):
            try:
                action()
                failures.append(f"a stranger can {what} {path}")
            except NoAuthError:
                print(f"ok   a stranger cannot {what} {path}", flush=True)
    zookeeper.stop()
    # the driver has three ports: that of the engine, and two of Spark. A port that never answers a stranger has refused too
    for port in sorted(cluster.listening(driver)):
        for user, password in (("mlro1", "anything"), ("analyst1", ""), ("kyuubi", "kyuubi")):
            outcome: list[str] = []

            def attempt(user: str = user, password: str = password, port: int = port, outcome: list[str] = outcome) -> None:
                try:
                    hive.Connection(host=driver["status"]["podIP"], port=port, username=user, password=password or None, auth="CUSTOM" if password else None)
                    outcome.append("open")
                except ImportError as error:      # the test itself is broken: this is no refusal
                    outcome.append(f"broken: {error}")
                except Exception as error:  # noqa: BLE001  (each port refuses in its own way)
                    outcome.append(f"{type(error).__name__}: {error}"[:200])

            thread = threading.Thread(target=attempt, daemon=True)
            thread.start()
            thread.join(15)
            answer = outcome[0] if outcome else "no answer"
            ok = answer != "open" and not answer.startswith("broken")
            print(f"{'ok  ' if ok else 'FAIL'} a stranger as {user} on the port {port} of the driver{' (the engine)' if port == engine_port else ''}: {answer}", flush=True)
            if not ok:
                failures.append(f"a stranger as {user} on the port {port} of the driver: {answer}")
    # the engine only closes the connection; it must do so because of the token, not because the test speaks another language
    if "Invalid engine access token" not in cluster.kubectl("logs", "-n", cluster.NAMESPACE, driver["metadata"]["name"]):
        failures.append("the engine did not say that the token of the stranger is wrong")


def walk(zookeeper, paths: list[str]) -> list[str]:
    found = []
    for path in paths:
        found.append(path)
        found += walk(zookeeper, [f"{path}/{child}" for child in zookeeper.get_children(path)])
    return found


def _status(method: str, url: str, token: str, body: dict | None = None) -> int:
    try:
        return uc_apply._request(method, url, token, body=body)[0]
    except OSError:
        return 0


if __name__ == "__main__":
    sys.exit(main())
