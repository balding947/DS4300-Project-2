# Pipeline image: Python 3.11 + Java 17 + PySpark 3.5 + Apache Iceberg + AWS connectors.
FROM python:3.11.18-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Extra jars placed on Spark's default classpath (pyspark/jars):
#   iceberg-spark-runtime + iceberg-aws-bundle -> Iceberg tables, AWS Glue catalog, S3FileIO
#   hadoop-aws + aws-java-sdk-bundle           -> s3a:// so Spark can read the raw (bronze) files
# hadoop-aws must match the Hadoop client bundled with PySpark 3.5 (3.3.4).
ARG ICEBERG_VERSION=1.10.2
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_V1_VERSION=1.12.262
RUN set -eux; \
    JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    MVN=https://repo1.maven.org/maven2; \
    curl -fsSL -o "$JARS/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
        "$MVN/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"; \
    curl -fsSL -o "$JARS/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
        "$MVN/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fsSL -o "$JARS/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
        "$MVN/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fsSL -o "$JARS/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar" \
        "$MVN/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_V1_VERSION}/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar"; \
    ls "$JARS" | grep -E 'iceberg|hadoop-aws|aws-java-sdk|hadoop-client'

COPY pipeline/ pipeline/
COPY run_pipeline.sh .
# Guard against Windows CRLF line endings breaking the shell script.
RUN sed -i 's/\r$//' run_pipeline.sh

CMD ["bash", "run_pipeline.sh"]
