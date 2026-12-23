# Kyoto Mobility Stream Analytics

Big Data Systems — Project 2. Real-time stream analytics over SUMO mobility data
for central Kyoto, comparing **Apache Spark Structured Streaming** against
**Apache Flink** on the same windowed workload.

```
SUMO CSV ──► Python producer ──► Kafka ──► Spark / Flink ──► Kafka ──► Folium consumer
                                 (fcd,              (pollution-results,
                                  emissions)        traffic-results)
```

---

## Input data

Two CSV files produced by a **SUMO** simulation of central Kyoto (OSM map). Both files use `;` as the separator, share the `timestep_time` and `vehicle_id` columns, and are sampled **every simulation second**. The producer streams them row by row into the Kafka topics `fcd` and `emissions`.

### `fcd.csv` — Floating Car Data (vehicle motion)

One row per (vehicle, second). Pure telemetry output: position, speed, heading. Feeds the **traffic** analytics (average street speed).

| timestep_time | vehicle_id   | vehicle_type         | vehicle_lane      | vehicle_angle | vehicle_slope | vehicle_speed | vehicle_pos | vehicle_x  | vehicle_y |
|--------------:|--------------|----------------------|-------------------|--------------:|--------------:|--------------:|------------:|-----------:|----------:|
| 0.00          | motorcycle0  | motorcycle_motorcycle| 28368657#2_0      | 274.44        | 0.00          | 13.89         | 2.30        | 135.776135 | 35.006216 |
| 0.00          | truck0       | truck_truck          | 1502800560#0_1    | 180.10        | 0.00          | 13.89         | 7.20        | 135.759699 | 35.003499 |
| 0.00          | veh0         | veh_passenger        | -146692636#1_0    | 91.07         | 0.00          | 13.89         | 5.10        | 135.744502 | 35.006129 |
| 1.00          | motorcycle0  | motorcycle_motorcycle| 28368657#2_0      | 274.44        | 0.00          | 12.48         | 14.78       | 135.775999 | 35.006225 |
| 1.00          | truck0       | truck_truck          | 1502800560#0_1    | 179.07        | 0.00          | 14.06         | 21.26       | 135.759700 | 35.003372 |
| 1.00          | veh0         | veh_passenger        | -146692636#1_0    | 91.07         | 0.00          | 12.88         | 17.98       | 135.744643 | 35.006126 |
| 1.00          | veh1         | veh_passenger        | -27702274#13_0    | 246.45        | 0.00          | 30.08         | 5.10        | 135.785924 | 34.989672 |
| 2.00          | motorcycle0  | motorcycle_motorcycle| 28368657#2_0      | 274.44        | 0.00          | 14.56         | 29.34       | 135.775840 | 35.006236 |
| 2.00          | truck0       | truck_truck          | 1502800560#0_1    | 179.07        | 0.00          | 13.58         | 34.84       | 135.759701 | 35.003250 |
| 2.00          | truck1       | truck_truck          | 48036442#3_0      | 267.86        | 0.00          | 12.72         | 7.20        | 135.748285 | 34.991561 |

- `timestep_time` — simulation time in seconds from start; the producer multiplies it by 1000 to form `event_time_ms`.
- `vehicle_speed` — speed in **m/s** (multiplied by 3.6 for km/h in the UI).
- `vehicle_lane` — SUMO lane ID shaped `<osm_way>_<index>`; a leading `-` marks the opposite direction. The Flink rule `REGEXP_EXTRACT(vehicle_lane, '^-?([0-9]+)', 1)` extracts the OSM way ID to join against the streets in `entities/kyoto.json`.
- `vehicle_x`, `vehicle_y` — longitude and latitude (SUMO is geo-referenced to OSM).
- `vehicle_pos` — distance from the start of the lane, in metres.

### `emissions.csv` — emissions and fuel consumption

One row per (vehicle, second). SUMO derives it from HBEFA emission models using vehicle type and current dynamics. Feeds the **pollution** analytics (CO2/NOx/noise within the POI radius).

| timestep_time | vehicle_id  | vehicle_CO2 | vehicle_NOx | vehicle_PMx | vehicle_fuel | vehicle_noise | vehicle_speed | vehicle_x  | vehicle_y |
|--------------:|-------------|------------:|------------:|------------:|-------------:|--------------:|--------------:|-----------:|----------:|
| 0.00          | motorcycle0 | 1937.28     | 2.48        | 0.55        | 628.19       | 64.57         | 13.89         | 135.776135 | 35.006216 |
| 0.00          | truck0      | 5080.59     | 3.34        | 1.83        | 1632.98      | 75.64         | 13.89         | 135.759699 | 35.003499 |
| 0.00          | veh0        | 2058.86     | 0.76        | 0.40        | 667.46       | 64.57         | 13.89         | 135.744502 | 35.006129 |
| 1.00          | motorcycle0 | 0.00        | 0.00        | 0.00        | 0.00         | 61.10         | 12.48         | 135.775999 | 35.006225 |
| 1.00          | truck0      | 6904.54     | 3.72        | 1.85        | 2219.14      | 76.42         | 14.06         | 135.759700 | 35.003372 |
| 1.00          | veh0        | 0.00        | 0.00        | 0.00        | 0.00         | 61.93         | 12.88         | 135.744643 | 35.006126 |
| 1.00          | veh1        | 5252.33     | 2.10        | 1.05        | 1702.75      | 73.93         | 30.08         | 135.785924 | 34.989672 |
| 2.00          | motorcycle0 | 3808.88     | 7.51        | 0.73        | 1235.02      | 71.69         | 14.56         | 135.775840 | 35.006236 |
| 2.00          | truck0      | 0.00        | 0.00        | 0.00        | 0.00         | 73.81         | 13.58         | 135.759701 | 35.003250 |
| 2.00          | truck1      | 4570.39     | 3.07        | 1.75        | 1468.97      | 74.86         | 12.72         | 135.748285 | 34.991561 |

**Remaining columns in the raw CSV** (not shown above for width):
`vehicle_CO`, `vehicle_HC`, `vehicle_electricity`, `vehicle_eclass` (HBEFA class, e.g. `HBEFA4/PC_petrol_Euro-4`),
`vehicle_type`, `vehicle_lane`, `vehicle_pos`, `vehicle_route`, `vehicle_angle`, `vehicle_waiting`.

**Notes**
- Units: `vehicle_CO2/CO/HC/NOx/PMx` in **mg/s**, `vehicle_fuel` in **mg/s**, `vehicle_noise` in **dB(A)**.
- Zeros mean the vehicle is currently running on electric drive or has stopped with no emissions (see `vehicle_electricity`).
- The same `vehicle_id` exists in both files — the producer does not join them; Flink/Spark aggregate per entity from `entities/kyoto.json`.

---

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
