FROM flink:1.18-scala_2.12

# Install Python and dependencies for PyFlink
USER root

RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# Install PyFlink and other dependencies
RUN pip3 install --no-cache-dir \
    apache-flink==1.18.0 \
    kafka-python==2.0.2 \
    psycopg2-binary==2.9.9 \
    redis==5.0.1

# Copy Flink connector JARs
RUN mkdir -p /opt/flink/lib
RUN wget -P /opt/flink/lib/ \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/3.0.2-1.18/flink-connector-kafka-3.0.2-1.18.jar \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar \
    https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar

# Copy job files
COPY *.py /opt/flink-jobs/

USER flink

WORKDIR /opt/flink

