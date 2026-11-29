"""
Phase 5 — PySpark Structured Streaming job.

Reads `emissions` and `fcd` from Kafka, matches each event against
entities/kyoto.json, windows by event-time (tumbling 60 s, 5 s watermark),
writes `pollution-results` and `traffic-results` back to Kafka.

Submit:
    ./run.sh spark /app/pipeline.py
"""
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, DoubleType, StringType, LongType


EMISSIONS_SCHEMA = StructType([
    StructField("timestep_time", DoubleType()),
    StructField("vehicle_CO", DoubleType()),
    StructField("vehicle_CO2", DoubleType()),
    StructField("vehicle_HC", DoubleType()),
    StructField("vehicle_NOx", DoubleType()),
    StructField("vehicle_PMx", DoubleType()),
    StructField("vehicle_angle", DoubleType()),
    StructField("vehicle_eclass", StringType()),
    StructField("vehicle_electricity", DoubleType()),
    StructField("vehicle_fuel", DoubleType()),
    StructField("vehicle_id", StringType()),
    StructField("vehicle_lane", StringType()),
    StructField("vehicle_noise", DoubleType()),
    StructField("vehicle_pos", DoubleType()),
    StructField("vehicle_route", StringType()),
    StructField("vehicle_speed", DoubleType()),
    StructField("vehicle_type", StringType()),
    StructField("vehicle_waiting", DoubleType()),
    StructField("vehicle_x", DoubleType()),
    StructField("vehicle_y", DoubleType()),
    StructField("event_time_ms", LongType()),
])

FCD_SCHEMA = StructType([
    StructField("timestep_time", DoubleType()),
    StructField("vehicle_angle", DoubleType()),
    StructField("vehicle_id", StringType()),
    StructField("vehicle_lane", StringType()),
    StructField("vehicle_pos", DoubleType()),
    StructField("vehicle_slope", DoubleType()),
    StructField("vehicle_speed", DoubleType()),
    StructField("vehicle_type", StringType()),
    StructField("vehicle_x", DoubleType()),
    StructField("vehicle_y", DoubleType()),
    StructField("event_time_ms", LongType()),
])

R_METERS = 6_371_000

def haversine_m(lat1, lon1, lat2, lon2):
    """Spark-expression Haversine distance in metres. No UDFs — pure built-ins."""
    phi1 = F.radians(lat1)
    phi2 = F.radians(lat2)
    dphi = F.radians(lat2 - lat1)
    dlam = F.radians(lon2 - lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(phi1) * F.cos(phi2) * F.sin(dlam / 2) ** 2
    return R_METERS * 2 * F.atan2(F.sqrt(a), F.sqrt(1 - a))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--entities", default="/entities/kyoto.json")
    ap.add_argument("--bootstrap", default="kafka:9094")
    ap.add_argument("--checkpoint-dir", default="/tmp/spark-checkpoints")
    args = ap.parse_args()

    ents = json.loads(Path(args.entities).read_text(encoding="utf-8"))
    radius_m = float(ents["radius_m"])

    spark = SparkSession.builder.appName("kyoto-mobility-spark").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    pois_df = F.broadcast(spark.createDataFrame(
        [(p["id"], p["name"], float(p["lon"]), float(p["lat"])) for p in ents["pois"]],
        ["entity_id", "entity_name", "poi_lon", "poi_lat"],
    ))

    streets_rows = [(s["id"], s["name"], int(w))
                    for s in ents["streets"] for w in s["osm_ways"]]
    streets_df = F.broadcast(spark.createDataFrame(
        streets_rows, ["entity_id", "entity_name", "osm_way"],
    ))

    # ---------- Pipeline A — pollution ----------
    emissions = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", "emissions")
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), EMISSIONS_SCHEMA).alias("ev"))
        .select("ev.*")
        .withColumn("event_time", (F.col("event_time_ms") / 1000).cast("timestamp"))
        .withWatermark("event_time", "5 seconds"))

    pollution = (emissions
        .crossJoin(pois_df)
        .withColumn("dist_m", haversine_m(
            F.col("vehicle_y"), F.col("vehicle_x"),
            F.col("poi_lat"), F.col("poi_lon")))
        .filter(F.col("dist_m") <= radius_m)
        .groupBy(F.window("event_time", "60 seconds"), F.col("entity_id"), F.col("entity_name"))
        .agg(
            F.approx_count_distinct("vehicle_id").alias("n_vehicles"),
            F.avg("vehicle_CO").alias("avg_co"),
            F.avg("vehicle_CO2").alias("avg_co2"),
            F.avg("vehicle_HC").alias("avg_hc"),
            F.avg("vehicle_NOx").alias("avg_nox"),
            F.avg("vehicle_PMx").alias("avg_pmx"),
            F.max("vehicle_noise").alias("max_noise"),
        ))

    pollution_out = pollution.select(
        F.lit(None).cast("string").alias("key"),
        F.to_json(F.struct(
            (F.col("window.start").cast("long") * 1000).alias("window_start_ms"),
            (F.col("window.end").cast("long") * 1000).alias("window_end_ms"),
            F.lit("poi").alias("entity_type"),
            F.col("entity_id"), F.col("entity_name"),
            F.col("n_vehicles"),
            F.col("avg_co"), F.col("avg_co2"), F.col("avg_hc"),
            F.col("avg_nox"), F.col("avg_pmx"), F.col("max_noise"),
        )).alias("value"),
    )

    # ---------- Pipeline B — traffic ----------
    fcd = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", "fcd")
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), FCD_SCHEMA).alias("ev"))
        .select("ev.*")
        .withColumn("event_time", (F.col("event_time_ms") / 1000).cast("timestamp"))
        .withColumn("osm_way", F.regexp_extract("vehicle_lane", r"^-?(\d+)", 1).cast("long"))
        .withWatermark("event_time", "5 seconds"))

    traffic = (fcd
        .join(streets_df, "osm_way")
        .groupBy(F.window("event_time", "60 seconds"), F.col("entity_id"), F.col("entity_name"))
        .agg(
            F.approx_count_distinct("vehicle_id").alias("n_vehicles"),
            F.avg("vehicle_speed").alias("avg_speed"),
        ))

    traffic_out = traffic.select(
        F.lit(None).cast("string").alias("key"),
        F.to_json(F.struct(
            (F.col("window.start").cast("long") * 1000).alias("window_start_ms"),
            (F.col("window.end").cast("long") * 1000).alias("window_end_ms"),
            F.lit("street").alias("entity_type"),
            F.col("entity_id"), F.col("entity_name"),
            F.col("n_vehicles"),
            F.col("avg_speed"),
        )).alias("value"),
    )

    # ---------- Start both streaming queries ----------
    q1 = (pollution_out.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("topic", "pollution-results-spark")
        .option("checkpointLocation", f"{args.checkpoint_dir}/pollution")
        .outputMode("append")
        .start())

    q2 = (traffic_out.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("topic", "traffic-results-spark")
        .option("checkpointLocation", f"{args.checkpoint_dir}/traffic")
        .outputMode("append")
        .start())

    print(f"pollution query: {q1.id}")
    print(f"traffic   query: {q2.id}")
    print("Spark UI: http://localhost:4040")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
