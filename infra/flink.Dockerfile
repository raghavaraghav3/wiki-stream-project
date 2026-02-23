FROM flink:latest

RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    ln -s /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

# Pin to match Flink cluster version 1.20.1
RUN pip3 install apache-flink==1.20.1

# Kafka connector
RUN wget -P /opt/flink/lib \
  https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar

# Iceberg runtime for Flink 1.20
RUN wget -P /opt/flink/lib \
  https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.8.1/iceberg-flink-runtime-1.20-1.8.1.jar

# S3/MinIO file I/O
RUN wget -P /opt/flink/lib \
  https://repo.maven.apache.org/maven2/org/apache/flink/flink-s3-fs-hadoop/1.20.1/flink-s3-fs-hadoop-1.20.1.jar

# Hadoop classes needed by Iceberg catalog factory
RUN wget -P /opt/flink/lib \
  https://repo.maven.apache.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar

# AWS SDK v2 bundle — needed by S3FileIO to connect to MinIO
RUN wget -P /opt/flink/lib \
  https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.8.1/iceberg-aws-bundle-1.8.1.jar