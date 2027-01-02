"""The one base SparkApplication of the DAGs (doc 08 s3.2 and s3.6).

Every job is built here, so that no job can forget its event log or run with the MinIO key of another identity. The admission
policies of the cluster enforce the second point too (deploy/k8s/admission-policies). No Airflow import: this is plain data.
"""
import os

# The identities that run jobs (ServiceAccount, MinIO user and key of the Secret minio-users have the same name).
IDENTITIES = ("svc-pipeline", "svc-detect", "svc-screen", "svc-case", "svc-eval", "svc-mlops")

SPARK_VERSION = "3.5.2"
MINIO_ENDPOINT = "http://minio.aml.svc.cluster.local:9000"
UC_URI = "http://unitycatalog-server.aml.svc.cluster.local:8080"
MLFLOW_URI = "http://mlflow.aml.svc.cluster.local:5000"
# In-cluster address of Keycloak; the tokens it issues still carry the public issuer, which is what Unity Catalog checks.
TOKEN_URL = "http://keycloak.platform.svc.cluster.local:8080/realms/aml/protocol/openid-connect/token"

# One log format for every job (deploy/images/spark/log4j2.properties). Spark's own default is replaced, not extended. The file is in the image
# and not in /opt/spark/conf, which Spark on Kubernetes hides behind its own ConfigMap.
LOG4J_FILE = "file:/opt/aml/conf/log4j2.properties"

BASE_CONF = {
    "spark.eventLog.enabled": "true",
    "spark.eventLog.dir": "s3a://aml-sparklogs/events",
    "spark.eventLog.rolling.enabled": "true",
    "spark.eventLog.compress": "true",
    # Delta tables, and the s3:// locations that Unity Catalog stores (the libraries are in deploy/images/spark)
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.endpoint": MINIO_ENDPOINT,
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.aws.credentials.provider": "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
    # Parquet files (Delta tables included) in ZSTD instead of Spark's default Snappy. Measured on one IBM day (2022-09-15, 3.8 million rows) on
    # 23 Dec 2026: silver.transaction 284 -> 178 MiB, transaction_ext 141 -> 84, txn_label 118 -> 67, bronze trans 111 -> 79. Snappy hardly
    # compresses the 32 hex characters of txn_id, which made up two thirds of silver. Level 9 saved only 1-3 more points, so the default level 3 stays.
    "spark.sql.parquet.compression.codec": "zstd",
}


# For the jobs that write one day into a table (transaction and daily). Spark splits a write into `spark.sql.shuffle.partitions` tasks and each task writes
# its own file. Adaptive execution normally merges the small partitions, but not for a DataFrame that was persisted, and the silver jobs persist their
# base once and read it for several tables. Measured with a local Spark on 22 Dec 2026: the same data gave 196 files with 200 partitions and 4 files with
# 4. In the cluster the default of 200 gave about 166 files of 1 MB for each IBM day and 230 files of 8 KB for each AMLGentex day: 280 000 small files.
# The jobs run on 1 or 2 executors of 2 cores, so more than 4 partitions only adds files. It is a setting of the job, not of the base template: a job that
# shuffles a lot of data may need more.
FEW_FILES_CONF = {"spark.sql.shuffle.partitions": "4"}


# How many executors a job gets, for every job. One leaves room for DataHub: with it on, a job of 2 (11.2 GiB) does not fit in the node,
# a job of 1 (7.0 GiB) does (doc 08 s10). For a long backfill of IBM: switch DataHub off and set 2, in one pull request; then back.
EXECUTORS = 1


def _java_options(name: str, identity: str, role: str, extra: str) -> str:
    """JVM options of a driver or an executor: the log configuration and the three values that every log line carries."""
    base = f"-Dlog4j2.configurationFile={LOG4J_FILE} -Daml.job={name} -Daml.identity={identity} -Daml.role={role}"
    return f"{base} {extra}".strip()


def _pod(identity: str, cores: int, memory: str) -> dict:
    """What driver and executors share: the key of their own identity, from the Secret, never in the spec."""
    return {
        "cores": cores,
        "memory": memory,
        "env": [{"name": "AWS_ACCESS_KEY_ID", "value": identity}],
        "envSecretKeyRefs": {"AWS_SECRET_ACCESS_KEY": {"name": "minio-users", "key": identity}},
    }


def spark_application(
    *,
    name: str,
    identity: str,
    main_file: str,
    main_class: str | None = None,
    catalogs: tuple[str, ...] = (),
    arguments: list[str] | None = None,
    image: str | None = None,
    spark_conf: dict[str, str] | None = None,
    driver_cores: int = 1,
    driver_memory: str = "2g",
    executors: int = EXECUTORS,
    executor_cores: int = 2,
    executor_memory: str = "3g",
    java_options: str = "",
) -> dict:
    """A SparkApplication for SparkKubernetesOperator(template_spec=...). `name` may hold Jinja, for example `{{ ds_nodash }}`.

    `main_file` is a jar (with `main_class`) or a Python file. `catalogs` are Unity Catalog catalogs the job uses by name: the
    driver then signs in as the identity (the connector of deploy/images/spark does it) and no token is written anywhere.
    `java_options` are extra JVM options for driver and executors; the log configuration is always there and cannot be dropped.
    """
    if identity not in IDENTITIES:
        raise ValueError(f"{identity!r} is not an identity that runs jobs; use one of {IDENTITIES}")
    protected = sorted(set(spark_conf or {}) & set(BASE_CONF))
    if protected:
        raise ValueError(f"these settings belong to the base template and cannot be changed by a job: {protected}")
    if "log4j" in java_options:
        raise ValueError("the log configuration belongs to the base template and cannot be changed by a job")
    catalog_conf = {}
    for catalog in catalogs:
        catalog_conf[f"spark.sql.catalog.{catalog}"] = "io.unitycatalog.spark.UCSingleCatalog"
        catalog_conf[f"spark.sql.catalog.{catalog}.uri"] = UC_URI
    driver = {**_pod(identity, driver_cores, driver_memory), "serviceAccount": identity,
              "javaOptions": _java_options(name, identity, "driver", java_options)}
    if catalogs:
        driver["env"] = [*driver["env"], {"name": "UC_OAUTH_TOKEN_URL", "value": TOKEN_URL}, {"name": "UC_OAUTH_CLIENT_ID", "value": identity}]
        driver["envSecretKeyRefs"] = {**driver["envSecretKeyRefs"], "UC_OAUTH_CLIENT_SECRET": {"name": "uc-clients", "key": identity}}
    kind = {"type": "Scala", "mainClass": main_class} if main_class else {"type": "Python", "pythonVersion": "3"}
    return {
        "apiVersion": "sparkoperator.k8s.io/v1beta2",
        "kind": "SparkApplication",
        "metadata": {"name": name},
        "spec": {
            **kind,
            "mode": "cluster",
            "sparkVersion": SPARK_VERSION,
            "image": image or os.environ.get("AML_SPARK_IMAGE", "set-AML_SPARK_IMAGE"),
            "mainApplicationFile": main_file,
            "arguments": list(arguments or []),
            "restartPolicy": {"type": "Never"},
            "sparkConf": {**BASE_CONF, **catalog_conf, **(spark_conf or {})},
            "driver": driver,
            "executor": {**_pod(identity, executor_cores, executor_memory), "instances": executors,
                         "javaOptions": _java_options(name, identity, "executor", java_options)},
        },
    }
