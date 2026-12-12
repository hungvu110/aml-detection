# syntax=docker/dockerfile:1
# Spark History Server image (doc 08 s3.6): the official Spark 3.5.2 plus the S3A jars that read event logs from MinIO.
# Doc 08 says the History Server runs from the shared Spark image. That image does not exist yet, so this minimal one
# is used until it does. It has the same Spark version as the jobs, so it can read their logs.
# Build: docker build -t aml-spark-history deploy/images/spark-history
FROM apache/spark:3.5.2-java17

USER root
# hadoop-aws 3.3.4 matches the Hadoop that Spark 3.5 is built with (doc 08 s3.5); 1.12.262 is the AWS SDK bundle that
# hadoop-aws 3.3.4 was built against. SHA-1 checked against Maven Central, SHA-256 pinned here.
ADD --checksum=sha256:53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD --checksum=sha256:873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5 --chmod=644 \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
USER spark
