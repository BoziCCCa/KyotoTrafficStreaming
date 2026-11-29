# Kyoto Mobility Stream Analytics

Big Data Systems — Project 2. Real-time stream analytics over SUMO mobility data
for central Kyoto, comparing **Apache Spark Structured Streaming** against
**Apache Flink** on the same windowed workload.

```
SUMO CSV ──► Python producer ──► Kafka ──► Spark / Flink ──► Kafka ──► Folium consumer
                                 (fcd,              (pollution-results,
                                  emissions)        traffic-results)
```

## Stacks

| Compose file                    | What it runs                                 | UI |
|---------------------------------|----------------------------------------------|----|
| `docker-compose.kafka.yml`      | Kafka (KRaft, single broker) + Kafka UI      | <http://localhost:8090> |
| `docker-compose.spark.yml`      | Spark master + 1–3 workers + history server  | <http://localhost:8080>, <http://localhost:18081> |
| `docker-compose.flink.yml`      | Flink JobManager + 1–3 TaskManagers          | <http://localhost:8091> |
| `docker-compose.spark-app.yml`  | PySpark submitter (joins the Spark cluster)  | <http://localhost:4040> while a job runs |
| `docker-compose.flink-app.yml`  | PyFlink submitter (submits to the JM)        | — |

The producer and consumer are **not** in Docker. They're plain Python scripts
that run on the host against the EXTERNAL Kafka listener. This keeps iteration
cycles fast and lets the consumer write its Folium HTML directly where you can
open it in a browser.

All stacks share the external Docker network `bigdata`, created by `start.sh`.

## Kafka listeners

| From                     | Bootstrap                 |
|--------------------------|---------------------------|
| Containers on `bigdata`  | `kafka:9094`              |
| Host (producer, consumer, Jupyter) | `localhost:9092` |

## Scripts

```bash
# bring stacks up
./start.sh kafka                # just Kafka + UI
./start.sh spark [1|2|3]        # Kafka + Spark cluster with N workers (default 2)
./start.sh flink [1|2|3]        # Kafka + Flink cluster with N TaskManagers
./start.sh all   [1|2|3]        # everything (benchmarking usually runs one engine at a time)

# submit jobs (in Docker, same network as Kafka/Spark/Flink)
./run.sh spark /app/job.py --window tumbling --size 60s ...
./run.sh flink /app/job.py --window sliding  --size 60s --slide 10s ...

# producer and consumer run on the host
pip install -r producer/requirements.txt -r consumer/requirements.txt
python producer/producer.py --input Data/Raw/fcd.csv --topic fcd --speed 10x
python consumer/consumer.py --topic pollution-results --out consumer/map.html

# tear down
./stop.sh                       # keeps Kafka data
./stop.sh --purge               # also wipes volumes and the network
```

## Phases

- [x] **1.** Repo setup, compose files, scripts
- [ ] **2.** Data exploration notebook
- [ ] **3.** Entity file from OpenStreetMap
- [ ] **4.** Python producer
- [ ] **5.** Spark Structured Streaming job
- [ ] **6.** PyFlink job (same CLI, same output schema)
- [ ] **7.** Consumer + Folium map
- [ ] **8.** Throughput + latency benchmarks (1/2/3 workers × window shapes)
- [ ] **9.** Presentation + final README

## Layout

```
spark_app/   PySpark jobs + Dockerfile (Kafka connector via --packages)
flink_app/   PyFlink jobs + Dockerfile (Flink + PyFlink + Kafka SQL connector JAR)
producer/    CSV → Kafka
consumer/    Kafka → Folium HTML
entities/    shared spatial entities (hospitals, schools, parks, stations, streets)
notebooks/   exploration + benchmark plotting
benchmarks/  harness + results.csv
Data/        SUMO CSVs (.gitignored)
```
