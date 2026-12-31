#!/bin/bash
# The start of the three pods that use this image. Spark starts its two with the word `driver` or `executor`.
set -euo pipefail
case "${1:-server}" in
  server) exec /opt/aml-sql/start.sh ;;
  driver)
    shift
    # the password of the list of the engines: from a Secret through the environment, never in the settings of the driver, which are in a ConfigMap
    exec /opt/entrypoint.sh driver --conf "spark.kyuubi.ha.zookeeper.auth.digest=kyuubi:${AML_ZK_PASSWORD:?}" "$@" ;;
  *) exec /opt/entrypoint.sh "$@" ;;
esac
