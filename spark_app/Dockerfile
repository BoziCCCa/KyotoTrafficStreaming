# Built on the same base image as the cluster, so the Spark, Java and Python
# versions in the application container always match the workers.
FROM bde2020/spark-base:3.3.0-hadoop3.3

ENV PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

WORKDIR /app
COPY . /app

# Everything after the image name in "docker compose run spark-app ..."
# replaces CMD and is passed to spark-submit (script path + its arguments).
# --packages pulls the Kafka source/sink connector matching Spark 3.3 / Scala 2.12.
# Ivy cache is mounted as a volume in docker-compose.spark-app.yml so this
# only downloads on the first run.
ENTRYPOINT ["/spark/bin/spark-submit", \
            "--master", "spark://spark-master:7077", \
            "--deploy-mode", "client", \
            "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0", \
            "--conf", "spark.jars.ivy=/root/.ivy2", \
            "--conf", "spark.sql.shuffle.partitions=8", \
            "--conf", "spark.sql.session.timeZone=UTC", \
            "--conf", "spark.eventLog.enabled=true", \
            "--conf", "spark.eventLog.dir=file:///tmp/spark-events"]
CMD ["/app/smoke_test.py"]
