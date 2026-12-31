# syntax=docker/dockerfile:1.7
# The SQL engine for people (doc 15): Kyuubi 1.13.0 on the Spark image of the jobs, so with the same Spark, Delta and Unity Catalog connector, plus the
# small classes of src/. Build context: this folder.
ARG SPARK_IMAGE=ghcr.io/hungvu110/aml-spark:sha-b9f1d4f
FROM apache/kyuubi:1.13.0 AS kyuubi

FROM ${SPARK_IMAGE}
USER root
COPY --from=kyuubi /opt/kyuubi /opt/kyuubi
COPY src /src
RUN <<'BUILD'
set -eu
scalac() { java -cp "/opt/spark/jars/*" scala.tools.nsc.Main "$@"; }
mkdir -p /tmp/server /tmp/engine /opt/aml-sql
scalac -d /tmp/server -classpath "$(ls /opt/kyuubi/jars/*.jar | tr '\n' ':')" /src/Seal.scala /src/EnvSecret.scala /src/KeycloakSignIn.scala /src/SessionGate.scala
jar cf /opt/kyuubi/jars/aml-sql-server.jar -C /tmp/server .
scalac -d /tmp/engine -classpath "$(ls /opt/spark/jars/*.jar | tr '\n' ':')/tmp/server" /src/ReadOnlyGuard.scala /src/AmlUcToken.scala /src/PersonCatalog.scala
mkdir -p /tmp/engine/io/github/aml/sql && cp /tmp/server/io/github/aml/sql/Seal*.class /tmp/engine/io/github/aml/sql/
# the token of the person replaces the token of the job
connector=$(ls /opt/spark/jars/*unitycatalog-spark*.jar)
jar uf "$connector" -C /tmp/engine io/unitycatalog
jar cf /opt/spark/jars/aml-sql-engine.jar -C /tmp/engine io/github
# a client can ask Kyuubi for Scala or Python instead of SQL: what starts them is replaced by code that refuses
mkdir /tmp/noscala
scalac -d /tmp/noscala -classpath "$(ls /opt/spark/jars/*.jar | tr '\n' ':')" /src/NoScala.scala /src/NoPython.scala
# only the object: the class ExecutePython of the engine stays, it is loaded and never made
find /tmp/noscala -name ExecutePython.class -delete
jar uf /opt/kyuubi/externals/engines/spark/kyuubi-spark-sql-engine_*.jar -C /tmp/noscala org
# in the jar of the engine itself: the class loader of Spark's own jars does not see the interface of Kyuubi that it implements
jar uf /opt/kyuubi/externals/engines/spark/kyuubi-spark-sql-engine_*.jar -C /tmp/server io/github/aml/sql/EnvSecret.class
ln -s "$(ls /opt/kyuubi/externals/engines/spark/kyuubi-spark-sql-engine_*.jar)" /opt/kyuubi/engine.jar
rm -f /usr/bin/python3* /usr/local/bin/python3*
rm -rf /src /tmp/server /tmp/engine /tmp/noscala /opt/kyuubi/externals/engines/spark/python
ls /opt/kyuubi/externals/engines/spark
chown -R 185:0 /opt/kyuubi
BUILD
COPY conf/kyuubi-defaults.conf conf/driver-pod.yaml conf/executor-pod.yaml start.sh entry.sh /opt/aml-sql/
RUN chmod 0755 /opt/aml-sql/start.sh /opt/aml-sql/entry.sh
ENV KYUUBI_HOME=/opt/kyuubi SPARK_HOME=/opt/spark KYUUBI_LOG_DIR=/tmp/kyuubi-log KYUUBI_PID_DIR=/tmp/kyuubi-pid KYUUBI_WORK_DIR_ROOT=/tmp/kyuubi-work
USER 185
EXPOSE 10010
# one image for three pods: the server, and the driver and the executor of the engine, which Spark starts with a word of its own
ENTRYPOINT ["/opt/aml-sql/entry.sh"]
CMD ["server"]
