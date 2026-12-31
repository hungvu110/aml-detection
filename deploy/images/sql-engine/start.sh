#!/bin/bash
# Starts Kyuubi: the fixed settings of the image, plus what depends on the environment. No secret is written: the keys stay in environment variables.
#   AML_UC_URI, AML_S3_ENDPOINT   the addresses the engine calls
#   AML_SQL_CATALOGS              the catalogs people see, with commas (also read by the lock on reads)
#   AML_ENGINE_MEMORY             heap of the engine (default 2g)
#   AML_TOKEN_DIR                 a folder in memory for the tokens of the people
set -euo pipefail
: "${AML_UC_URI:?}" "${AML_S3_ENDPOINT:?}" "${AML_SQL_CATALOGS:?}" "${AML_TOKEN_DIR:?}"
export KYUUBI_CONF_DIR=/tmp/kyuubi-conf
mkdir -p "$KYUUBI_CONF_DIR" /tmp/kyuubi-work
{
  cat /opt/aml-sql/kyuubi-defaults.conf
  echo "spark.driver.memory ${AML_ENGINE_MEMORY:-2g}"
  echo "spark.hadoop.fs.s3a.endpoint ${AML_S3_ENDPOINT}"
  for catalog in ${AML_SQL_CATALOGS//,/ }; do
    echo "spark.sql.catalog.${catalog} io.unitycatalog.spark.UCSingleCatalog"
    echo "spark.sql.catalog.${catalog}.uri ${AML_UC_URI}"
  done
} > "$KYUUBI_CONF_DIR/kyuubi-defaults.conf"
exec /opt/kyuubi/bin/kyuubi run
