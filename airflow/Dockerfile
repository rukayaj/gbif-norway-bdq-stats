FROM apache/airflow:2.10.0-python3.11

USER root

ARG TARGETARCH
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-${TARGETARCH:-amd64}
ENV SPARK_VERSION=3.5.1
ENV HADOOP_VERSION=3
ENV SPARK_HOME=/opt/spark

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jdk curl unzip procps && \
    rm -rf /var/lib/apt/lists/*

RUN curl -LfO https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz && \
    tar -xzf spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz && \
    mv spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} ${SPARK_HOME} && \
    rm spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz

ENV PATH="${PATH}:${JAVA_HOME}/bin:${SPARK_HOME}/bin"

USER airflow

RUN pip install --no-cache-dir \
    boto3 \
    pandas \
    pyarrow \
    s3fs \
    sqlalchemy \
    psycopg2-binary \
    elasticsearch \
    httpx \
    fastapi \
    pyyaml
