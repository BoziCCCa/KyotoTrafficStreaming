"""
Phase 6 — PyFlink Table API streaming job.

Reads `emissions` and `fcd` from Kafka, matches against entities/kyoto.json,
windows by event-time (tumbling 60 s, 5 s watermark), writes
`pollution-results` and `traffic-results`.

Submit:
    ./run.sh flink /app/pipeline.py
"""
import argparse, json
from pathlib import Path
from pyflink.table import EnvironmentSettings, TableEnvironment

R_METERS = 6_371_000

# Haversine distance in metres as a Flink SQL expression. No UDFs.
HAV = (
    "2 * {R} * ATAN2("
    "SQRT(POWER(SIN(RADIANS(({lat2}-{lat1})/2)),2)"
    " + COS(RADIANS({lat1}))*COS(RADIANS({lat2}))"
    "*POWER(SIN(RADIANS(({lon2}-{lon1})/2)),2)),"
    "SQRT(1 - (POWER(SIN(RADIANS(({lat2}-{lat1})/2)),2)"
    " + COS(RADIANS({lat1}))*COS(RADIANS({lat2}))"
    "*POWER(SIN(RADIANS(({lon2}-{lon1})/2)),2))))"
)


def lit(s):
    return "'" + s.replace("'", "''") + "'"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--entities", default="/entities/kyoto.json")
    ap.add_argument("--bootstrap", default="kafka:9094")
    args = ap.parse_args()

    ents = json.loads(Path(args.entities).read_text(encoding="utf-8"))
    radius_m = float(ents["radius_m"])

    t = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())

    t.get_config().set("table.exec.source.idle-timeout", "30 s")

    pois_vals = ", ".join(
        f"({lit(p['id'])}, {lit(p['name'])}, CAST({p['lon']} AS DOUBLE), CAST({p['lat']} AS DOUBLE))"
        for p in ents["pois"]
    )
    t.execute_sql(f"""
        CREATE TEMPORARY VIEW pois (entity_id, entity_name, poi_lon, poi_lat) AS
        SELECT * FROM (VALUES {pois_vals})
    """)
    streets_vals = ", ".join(
        f"({lit(s['id'])}, {lit(s['name'])}, CAST({int(w)} AS BIGINT))"
        for s in ents["streets"] for w in s["osm_ways"]
    )
    t.execute_sql(f"""
        CREATE TEMPORARY VIEW streets (entity_id, entity_name, osm_way) AS
        SELECT * FROM (VALUES {streets_vals})
    """)

    def kafka_src(name, topic, cols, group, computed=""):
        extra = ("," + computed) if computed else ""
        t.execute_sql(f"""
            CREATE TEMPORARY TABLE {name} (
                {cols},
                event_time_ms BIGINT,
                event_time AS TO_TIMESTAMP(FROM_UNIXTIME(event_time_ms / 1000)){extra},
                WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
            ) WITH (
                'connector' = 'kafka',
                'topic' = '{topic}',
                'properties.bootstrap.servers' = '{args.bootstrap}',
                'properties.group.id' = '{group}',
                'scan.startup.mode' = 'earliest-offset',
                'format' = 'json',
                'json.ignore-parse-errors' = 'true'
            )
        """)

    def kafka_sink(name, topic, cols):
        t.execute_sql(f"""
            CREATE TEMPORARY TABLE {name} ({cols}) WITH (
                'connector' = 'kafka',
                'topic' = '{topic}',
                'properties.bootstrap.servers' = '{args.bootstrap}',
                'format' = 'json'
            )
        """)

    kafka_src("emissions_src", "emissions", """
        timestep_time DOUBLE, vehicle_CO DOUBLE, vehicle_CO2 DOUBLE,
        vehicle_HC DOUBLE, vehicle_NOx DOUBLE, vehicle_PMx DOUBLE,
        vehicle_angle DOUBLE, vehicle_eclass STRING,
        vehicle_electricity DOUBLE, vehicle_fuel DOUBLE,
        vehicle_id STRING, vehicle_lane STRING, vehicle_noise DOUBLE,
        vehicle_pos DOUBLE, vehicle_route STRING, vehicle_speed DOUBLE,
        vehicle_type STRING, vehicle_waiting DOUBLE,
        vehicle_x DOUBLE, vehicle_y DOUBLE
    """, "kyoto-flink-pollution")

    kafka_src("fcd_src", "fcd", """
        timestep_time DOUBLE, vehicle_angle DOUBLE,
        vehicle_id STRING, vehicle_lane STRING,
        vehicle_pos DOUBLE, vehicle_slope DOUBLE,
        vehicle_speed DOUBLE, vehicle_type STRING,
        vehicle_x DOUBLE, vehicle_y DOUBLE
    """, "kyoto-flink-traffic",
    "osm_way AS CAST(REGEXP_EXTRACT(vehicle_lane, '^-?([0-9]+)', 1) AS BIGINT)")

    kafka_sink("pollution_sink", "pollution-results", """
        window_start_ms BIGINT, window_end_ms BIGINT,
        entity_type STRING, entity_id STRING, entity_name STRING,
        n_vehicles BIGINT,
        avg_co DOUBLE, avg_co2 DOUBLE, avg_hc DOUBLE,
        avg_nox DOUBLE, avg_pmx DOUBLE, max_noise DOUBLE
    """)
    kafka_sink("traffic_sink", "traffic-results", """
        window_start_ms BIGINT, window_end_ms BIGINT,
        entity_type STRING, entity_id STRING, entity_name STRING,
        n_vehicles BIGINT, avg_speed DOUBLE
    """)

    # TIMESTAMP -> epoch millis. Windows land on second boundaries, lossless.
    def ms(col):
        return f"UNIX_TIMESTAMP(DATE_FORMAT({col}, 'yyyy-MM-dd HH:mm:ss')) * 1000"

    # Using the "grouping window" syntax (GROUP BY TUMBLE(col, interval))
    # instead of the newer Window TVF. The TVF form breaks when we join its
    # output with the bounded pois/streets tables — the planner stops seeing
    # it as a window aggregate and produces an update stream the Kafka sink
    # can't consume. Grouping windows handle the join-then-aggregate pattern
    # as append-only out of the box.
    hav_poi = HAV.format(R=R_METERS, lat1="e.vehicle_y", lon1="e.vehicle_x",
                         lat2="p.poi_lat", lon2="p.poi_lon")
    W = "INTERVAL '60' SECOND"

    stmts = t.create_statement_set()
    stmts.add_insert_sql(f"""
        INSERT INTO pollution_sink
        SELECT {ms(f"TUMBLE_START(e.event_time, {W})")} AS window_start_ms,
               {ms(f"TUMBLE_END(e.event_time, {W})")}   AS window_end_ms,
               CAST('poi' AS STRING) AS entity_type,
               p.entity_id, p.entity_name,
               COUNT(DISTINCT e.vehicle_id) AS n_vehicles,
               AVG(e.vehicle_CO) AS avg_co, AVG(e.vehicle_CO2) AS avg_co2,
               AVG(e.vehicle_HC) AS avg_hc, AVG(e.vehicle_NOx) AS avg_nox,
               AVG(e.vehicle_PMx) AS avg_pmx, MAX(e.vehicle_noise) AS max_noise
        FROM emissions_src AS e, pois AS p
        WHERE {hav_poi} <= {radius_m}
        GROUP BY TUMBLE(e.event_time, {W}), p.entity_id, p.entity_name
    """)
    stmts.add_insert_sql(f"""
        INSERT INTO traffic_sink
        SELECT {ms(f"TUMBLE_START(f.event_time, {W})")} AS window_start_ms,
               {ms(f"TUMBLE_END(f.event_time, {W})")}   AS window_end_ms,
               CAST('street' AS STRING) AS entity_type,
               s.entity_id, s.entity_name,
               COUNT(DISTINCT f.vehicle_id) AS n_vehicles,
               AVG(f.vehicle_speed) AS avg_speed
        FROM fcd_src AS f JOIN streets AS s ON s.osm_way = f.osm_way
        GROUP BY TUMBLE(f.event_time, {W}), s.entity_id, s.entity_name
    """)
    stmts.execute()
    print("Flink job submitted. JobManager UI: http://localhost:8091")


if __name__ == "__main__":
    main()
