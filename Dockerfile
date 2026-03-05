# syntax=docker/dockerfile:1.4
# ============================================
# Dockerfile for Vietnamese Fake News Detection
# ============================================
FROM python:3.10-slim

# Cài đặt dependencies hệ thống
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    wget \
    netcat-openbsd \
    postgresql-client \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Tải và cài đặt OpenJDK 17 (Eclipse Temurin) trực tiếp
ENV JAVA_HOME=/opt/java/openjdk
RUN mkdir -p ${JAVA_HOME} && \
    curl -fsSL https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.9%2B9/OpenJDK17U-jre_x64_linux_hotspot_17.0.9_9.tar.gz \
    | tar -xz -C ${JAVA_HOME} --strip-components=1

ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Cài đặt Apache Spark
ENV SPARK_VERSION=3.4.1
ENV HADOOP_VERSION=3
RUN curl -fsSL https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    | tar -xz -C /opt/ \
    && ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark

ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

# Tạo thư mục ứng dụng
WORKDIR /app

# Upgrade pip trước khi cài đặt packages
RUN pip install --upgrade pip

# Copy requirements và cài đặt (sử dụng cache để không tải lại)
COPY fake_news_streaming/requirements.txt /app/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

# Cài thêm các packages cần thiết (sử dụng cache)
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install \
    kafka-python \
    confluent-kafka \
    psycopg2-binary \
    streamlit \
    pyspark==3.4.1 \
    torch \
    transformers==4.36.0 \
    sentencepiece \
    underthesea

# Copy source code
COPY fake_news_streaming/scripts /app/scripts
COPY fake_news_streaming/streamlit /app/streamlit
COPY fake_news_streaming/data /app/data
COPY result /app/models
COPY dag /app/dag

# Tạo entrypoint script
COPY scripts/entrypoint.py /app/scripts/entrypoint.py

# Expose ports
EXPOSE 8502

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -f http://localhost:8502/_stcore/health || exit 1

# Default command
CMD ["python", "/app/scripts/entrypoint.py"]
