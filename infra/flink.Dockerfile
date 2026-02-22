FROM flink:latest

# Install Python for PyFlink
RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    ln -s /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

# Install PyFlink — must match Flink image version
RUN pip3 install apache-flink

# Kafka SQL Connector
RUN wget -P /opt/flink/lib \
  https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar