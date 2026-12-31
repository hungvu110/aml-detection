#!/bin/bash
# Starts the server of Kyuubi: the fixed settings of the image, plus what depends on the environment. The keys stay in environment variables, except the password
# of the list of the engines, which Kyuubi only takes from its settings: they are in a file of this pod that only this user can read.
#   AML_UC_URI, AML_S3_ENDPOINT       the addresses the engine calls
#   AML_SQL_CATALOGS                  the catalogs people see, with commas (also read by the lock on reads)
#   AML_ENGINE_IMAGE, AML_ENGINE_PULL, AML_NAMESPACE, AML_SERVICE_ACCOUNT   the pods of the engine: this same image
#   AML_DRIVER_MEMORY, AML_EXECUTOR_MEMORY, AML_EXECUTOR_CORES              their size; the driver gets 512 MiB more than its heap, the executor 640 MiB
#   AML_ENGINE_IDLE                   how long the engine waits without a connection before it stops
#   AML_MINIO_SECRET, AML_MINIO_KEY   the Secret with the MinIO key of the engine, and the key in it, which is also the MinIO user
#   AML_INTERNAL_SECRET               the Secret with the keys that the server shares with the driver: seal, internal, zookeeper (and spark, which the pods of the engine mount)
#   AML_ZK_PASSWORD, AML_SEAL_KEY, AML_INTERNAL_KEY   those keys, for the server itself
set -euo pipefail
: "${AML_UC_URI:?}" "${AML_S3_ENDPOINT:?}" "${AML_SQL_CATALOGS:?}" "${AML_ENGINE_IMAGE:?}" "${AML_NAMESPACE:?}" "${AML_SERVICE_ACCOUNT:?}" "${AML_MINIO_SECRET:?}"
: "${AML_MINIO_KEY:?}" "${AML_INTERNAL_SECRET:?}" "${AML_ZK_PASSWORD:?}" "${AML_SEAL_KEY:?}" "${AML_INTERNAL_KEY:?}"
umask 077
export KYUUBI_CONF_DIR=/tmp/kyuubi-conf
mkdir -p "$KYUUBI_CONF_DIR" /tmp/kyuubi-work
{
  cat /opt/aml-sql/kyuubi-defaults.conf
  echo "kyuubi.ha.zookeeper.auth.digest kyuubi:${AML_ZK_PASSWORD}"
  echo "kyuubi.session.engine.idle.timeout ${AML_ENGINE_IDLE:-PT15M}"
  echo "kyuubi.kubernetes.namespace ${AML_NAMESPACE}"
  echo "kyuubi.session.engine.spark.main.resource local://$(ls /opt/kyuubi/externals/engines/spark/kyuubi-spark-sql-engine_*.jar)"
  echo "spark.master k8s://https://${KUBERNETES_SERVICE_HOST:?}:${KUBERNETES_SERVICE_PORT:?}"
  echo "spark.kubernetes.namespace ${AML_NAMESPACE}"
  echo "spark.kubernetes.container.image ${AML_ENGINE_IMAGE}"
  echo "spark.kubernetes.container.image.pullPolicy ${AML_ENGINE_PULL:-IfNotPresent}"
  echo "spark.kubernetes.authenticate.driver.serviceAccountName ${AML_SERVICE_ACCOUNT}"
  echo "spark.kubernetes.authenticate.executor.serviceAccountName ${AML_SERVICE_ACCOUNT}"
  echo "spark.driver.memory ${AML_DRIVER_MEMORY:-1g}"
  echo "spark.executor.memory ${AML_EXECUTOR_MEMORY:-1g}"
  echo "spark.executor.cores ${AML_EXECUTOR_CORES:-2}"
  echo "spark.kubernetes.driver.request.cores 100m"
  echo "spark.kubernetes.driver.limit.cores 1"
  echo "spark.kubernetes.executor.request.cores 200m"
  echo "spark.kubernetes.executor.limit.cores ${AML_EXECUTOR_CORES:-2}"
  echo "spark.kubernetes.driverEnv.AML_SQL_CATALOGS ${AML_SQL_CATALOGS}"
  echo "spark.kubernetes.driverEnv.AWS_ACCESS_KEY_ID ${AML_MINIO_KEY}"
  echo "spark.executorEnv.AWS_ACCESS_KEY_ID ${AML_MINIO_KEY}"
  echo "spark.kubernetes.driver.secretKeyRef.AWS_SECRET_ACCESS_KEY ${AML_MINIO_SECRET}:${AML_MINIO_KEY}"
  echo "spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY ${AML_MINIO_SECRET}:${AML_MINIO_KEY}"
  echo "spark.kubernetes.driver.secretKeyRef.AML_SEAL_KEY ${AML_INTERNAL_SECRET}:seal"
  echo "spark.kubernetes.driver.secretKeyRef.AML_INTERNAL_KEY ${AML_INTERNAL_SECRET}:internal"
  echo "spark.kubernetes.driver.secretKeyRef.AML_ZK_PASSWORD ${AML_INTERNAL_SECRET}:zookeeper"
  echo "spark.hadoop.fs.s3a.endpoint ${AML_S3_ENDPOINT}"
  for catalog in ${AML_SQL_CATALOGS//,/ }; do
    echo "spark.sql.catalog.${catalog} io.github.aml.sql.PersonCatalog"
    echo "spark.sql.catalog.${catalog}.uri ${AML_UC_URI}"
  done
} > "$KYUUBI_CONF_DIR/kyuubi-defaults.conf"
exec /opt/kyuubi/bin/kyuubi run
