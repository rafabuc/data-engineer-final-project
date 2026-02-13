# Spark Dockerfile for Data Pipeline
# Custom build with Python 3.11 and Spark 3.5.0

FROM python:3.11-slim

# Set environment variables
ENV SPARK_VERSION=3.5.0 \
    HADOOP_VERSION=3 \
    SPARK_HOME=/opt/spark \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:$PYTHONPATH \
    PATH=$PATH:/opt/spark/bin:/opt/spark/sbin

# Install system dependencies including Java
RUN apt-get update && apt-get install -y --no-install-recommends \
    wget \
    procps \
    curl \
    openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/*

# Download and install Spark
RUN wget -q https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    && tar -xzf spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    && mv spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} ${SPARK_HOME} \
    && rm spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz

# Download PostgreSQL JDBC driver
RUN wget -q https://jdbc.postgresql.org/download/postgresql-42.7.1.jar \
    -O ${SPARK_HOME}/jars/postgresql-42.7.1.jar

# Download BigQuery connector for Spark 3.5 + Scala 2.12
RUN wget -q https://storage.googleapis.com/spark-lib/bigquery/spark-3.5-bigquery-0.37.0.jar \
    -O ${SPARK_HOME}/jars/spark-3.5-bigquery-0.37.0.jar

# Copy Python requirements
COPY requirements.txt /tmp/requirements.txt

# Install Python dependencies (with newer versions)
RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    rm /tmp/requirements.txt

# Create directories
RUN mkdir -p /app/spark_jobs /app/data /app/config && \
    chmod -R 777 /app

WORKDIR /app

# Expose Spark ports
EXPOSE 8080 7077 4040 8081

# Default command
CMD ["/bin/bash"]
