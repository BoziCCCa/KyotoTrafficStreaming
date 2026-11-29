# One image used for the Flink JobManager, TaskManagers, and the PyFlink
# submitter. Keeping them identical guarantees matching JVM, PyFlink and
# connector versions.
FROM flink:1.18.1-scala_2.12-java11

# Python 3 + PyFlink. PyFlink bundles the Table/DataStream API clients and
# the python gateway; all heavy lifting still runs on the TaskManager JVMs.
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sf /usr/bin/python3 /usr/bin/python

RUN pip3 install --no-cache-dir apache-flink==1.18.1

# Kafka connector for Table API / SQL. Lives in /opt/flink/lib/ so every
# JobManager and TaskManager loads it at startup.
# ADD stamps the file 0600 owned by root, which the `flink` runtime user
# can't read — the JVM silently skips it and KafkaSource ends up as
# ClassNotFoundException at job init. chmod makes it world-readable.
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar /opt/flink/lib/flink-sql-connector-kafka-3.0.2-1.18.jar

WORKDIR /app
