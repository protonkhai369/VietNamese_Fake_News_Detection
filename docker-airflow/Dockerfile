# ============================================
# Dockerfile for Airflow with required dependencies
# ============================================
FROM apache/airflow:2.7.3-python3.10

USER root

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    wget \
    netcat-openbsd \
    postgresql-client \
    default-jdk \
    && rm -rf /var/lib/apt/lists/*

# Install Kafka CLI tools (use archive for stable download)
ENV KAFKA_VERSION=3.6.0
RUN curl -fsSL https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz \
    | tar -xz -C /opt/ \
    && ln -s /opt/kafka_2.13-${KAFKA_VERSION} /opt/kafka

ENV PATH="/opt/kafka/bin:${PATH}"

# Install Spark
ENV SPARK_VERSION=3.4.1
ENV HADOOP_VERSION=3
RUN curl -fsSL https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    | tar -xz -C /opt/ \
    && ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark

ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
