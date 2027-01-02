# syntax=docker/dockerfile:1.7
# Build context is the repository root (docker build -f deploy/images/spark/Dockerfile .), because the image also carries `ingestion/`.
# The Spark image of the jobs (doc 08 s3.2 and s3.5): Spark 3.5.2 with Delta 3.2.1, S3A and the Unity Catalog connector 0.2.0 with one
# patch (patch_connector.py). Still missing from the image of doc 08: the OPA extension (not written), the DataHub plugin and GX.
FROM apache/spark:3.5.2-scala2.12-java17-python3-ubuntu AS build
USER root
# let Spark's own resolver find the libraries and what they depend on
RUN /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy \
      --packages io.delta:delta-spark_2.12:3.2.1,io.unitycatalog:unitycatalog-spark_2.12:0.2.0,org.apache.hadoop:hadoop-aws:3.3.4 \
      --class org.apache.spark.examples.SparkPi /opt/spark/examples/jars/spark-examples_2.12-3.5.2.jar 1 >/dev/null

# the one source file that is patched, exactly the released one
ADD --checksum=sha256:8993eadb7fb4c8dc0e409e273e43403060ee27a66262b3efc09be7e1b9b2b85f \
    https://raw.githubusercontent.com/unitycatalog/unitycatalog/v0.2.0/connectors/spark/src/main/scala/io/unitycatalog/spark/UCSingleCatalog.scala /src/
COPY deploy/images/spark/patch_connector.py deploy/images/spark/CredentialPropsCheck.scala deploy/images/spark/AmlUcToken.scala deploy/images/spark/AmlUcTokenCheck.scala /src/
# only to compile that file (Azure and GCS classes it mentions, "provided" in the connector's build); not copied into the image
ADD --checksum=sha256:8b1ab369737e9a2cf3251a7c1fb6f6176db6aee21df1ea4a810c317b190d036d \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-azure/3.4.0/hadoop-azure-3.4.0.jar /compile-only/
ADD --checksum=sha256:41535f3b072ccad3e0b917d8ac7615a8a4167c870f02e3b177c0bbc4479eeada \
    https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/util-hadoop/3.0.2/util-hadoop-3.0.2.jar /compile-only/
RUN <<'EOF'
set -eu
jar=$(ls /tmp/ivy/jars/io.unitycatalog_unitycatalog-spark_2.12-0.2.0.jar)
cp="/opt/spark/jars/*:$(ls /tmp/ivy/jars/*.jar | tr '\n' ':')"
scalac() { java -cp "/opt/spark/jars/*" scala.tools.nsc.Main -classpath "$cp" "$@"; }

mkdir -p /tmp/check /tmp/classes
scalac -d /tmp/check /src/CredentialPropsCheck.scala
if java -ea -cp "/tmp/check:$cp" CredentialPropsCheck >/dev/null 2>&1; then
  echo "the unpatched connector passes the check: upstream fixed it, drop the patch"; exit 1
fi

python3 /src/patch_connector.py /src/UCSingleCatalog.scala
cp="$cp$(ls /compile-only/*.jar | tr '\n' ':')"
scalac -d /tmp/classes /src/UCSingleCatalog.scala /src/AmlUcToken.scala
jar uf "$jar" -C /tmp/classes .
java -ea -cp "/tmp/check:$cp" CredentialPropsCheck
scalac -d /tmp/check -classpath "$cp$jar" /src/AmlUcTokenCheck.scala
java -ea -cp "/tmp/check:$jar:$cp" AmlUcTokenCheck

# only what Spark does not bring itself: two versions of one library on the class path is asking for trouble
mkdir /out
for f in /tmp/ivy/jars/*.jar; do
  name=$(basename "$f"); name=${name#*_}                       # <artifact>-<version>.jar
  artifact=$(echo "$name" | sed -E 's/-[0-9][^-]*(-[A-Za-z]+)?\.jar$//')
  ls /opt/spark/jars/"$artifact"-[0-9]*.jar >/dev/null 2>&1 || cp "$f" "/out/$name"
done
ls /out
EOF

FROM apache/spark:3.5.2-scala2.12-java17-python3-ubuntu
USER root
COPY --from=build /out/ /opt/spark/jars/
# The quality gate (doc 08 s8): Great Expectations runs on the Spark of this image (checked on 17 Dec 2026: six expectations on a DataFrame).
# pyspark is not installed by pip: the one of Spark is used.
# lightgbm and pyarrow: the model that scores the transfers of IBM is trained in the driver, on rows that Arrow brings there.
# rapidfuzz: the name comparison of UC2 (libs/common); 3.14.5 is the last version for the Python 3.10 of this image.
RUN pip install --no-cache-dir great_expectations==1.25.0 "pyyaml>=6" rapidfuzz==3.14.5 lightgbm==4.6.0 pyarrow==18.1.0 && python3 -c "import lightgbm, pyarrow, pandas"      # lightgbm needs libgomp of the system: a build without it must fail here
COPY deploy/images/spark/uc_smoke.py deploy/images/spark/landing_to_bronze.py deploy/images/spark/bronze_to_silver_static.py deploy/images/spark/bronze_to_silver_transaction.py deploy/images/spark/bronze_to_labels_static.py deploy/images/spark/silver_to_daily.py deploy/images/spark/silver_to_features.py deploy/images/spark/silver_to_transfer_features.py deploy/images/spark/score_customers.py deploy/images/spark/detect_rules.py deploy/images/spark/detect_graph.py deploy/images/spark/load_watchlist.py deploy/images/spark/screen_names.py deploy/images/spark/measure.py deploy/images/spark/try_thresholds.py deploy/images/spark/train_transfer_model.py deploy/images/spark/score_transfers.py deploy/images/spark/maintain_tables.py /opt/aml/
# our own packages, one folder each (no pip in this image): the jobs of ingestion/ and processing/, and the quality gate of governance/
COPY ingestion/src/aml_ingestion /opt/aml/lib/aml_ingestion
COPY governance/src/aml_governance /opt/aml/lib/aml_governance
# the one function that normalises and scores names (doc 09, rule 4); its package is called aml_common, as the library of the DAGs, which is not in this image
COPY libs/common/src/aml_common /opt/aml/lib/aml_common
COPY processing/src/aml_processing /opt/aml/lib/aml_processing
# the data contracts: their rules are the checks of the quality gate (read at run time, see ingestion/src/aml_ingestion/job.py)
COPY contracts /opt/aml/contracts
# the reference data that no source generates (the exchange rates; reference/README.md)
COPY reference /opt/aml/reference
# the log format of every job (see the file); dags/aml_common/spark_app.py points every SparkApplication at it
COPY deploy/images/spark/log4j2.properties /opt/aml/conf/log4j2.properties
ENV PYTHONPATH=/opt/aml/lib
USER 185
