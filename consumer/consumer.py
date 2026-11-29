"""
Phase 7 — Kafka -> Folium map consumer.

Reads the four result topics from Kafka (two per engine), keeps the latest
window per (engine, entity), writes map.html with the Flink and Spark maps
stacked for side-by-side comparison.

Usage:
    python consumer/consumer.py              # drain + render once + exit
    python consumer/consumer.py --live       # re-poll and re-render every --interval seconds
"""
import argparse, json, os, time
from collections import defaultdict
from pathlib import Path

import folium
import requests
from confluent_kafka import Consumer, KafkaError, TopicPartition, OFFSET_BEGINNING

BASE = Path(__file__).resolve().parent.parent
ENT_FILE = BASE / "entities" / "kyoto.json"
OUT_DIR = BASE / "consumer"
GEOM_CACHE = OUT_DIR / "_street_geometry.json"

ENGINES = {
    "flink": ["pollution-results",       "traffic-results"],
    "spark": ["pollution-results-spark", "traffic-results-spark"],
}
TOPIC_TO_ENGINE = {t: e for e, ts in ENGINES.items() for t in ts}

OVERPASS_MIRRORS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
]
TILES = "https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}"
TILE_ATTR = "Tiles © Esri"


def overpass(query, timeout=90):
    for url in OVERPASS_MIRRORS:
        try:
            r = requests.post(url, data={"data": query},
                              headers={"User-Agent": "kyoto-mobility-consumer"},
                              timeout=timeout)
            r.raise_for_status()
            return r.json()
        except requests.RequestException as e:
            print(f"  {url}: {e}")
    raise RuntimeError("all Overpass mirrors failed")


def load_street_geometry(streets):
    if GEOM_CACHE.exists():
        return json.loads(GEOM_CACHE.read_text(encoding="utf-8"))

    ways = sorted({w for s in streets for w in s["osm_ways"]})
    print(f"Fetching OSM geometry for {len(ways)} ways...")
    q = f"[out:json][timeout:60];way(id:{','.join(str(w) for w in ways)});out geom;"
    way_pts = {e["id"]: [(n["lon"], n["lat"]) for n in e.get("geometry", [])]
               for e in overpass(q)["elements"] if e["type"] == "way"}

    geom = {s["id"]: [way_pts[w] for w in s["osm_ways"] if way_pts.get(w)]
            for s in streets}
    geom = {k: v for k, v in geom.items() if v}
    GEOM_CACHE.write_text(json.dumps(geom, indent=2), encoding="utf-8")
    print(f"Cached geometry for {len(geom)} streets")
    return geom


def heat_color(t):
    t = max(0.0, min(1.0, t))
    if t < 0.5:
        r, g = int(510 * t), 200
    else:
        r, g = 200, int(400 - 400 * t)
    return f"#{r:02x}{g:02x}00"


def minmax(latest, entity_type, key):
    vals = [rec[key] for recs in latest.values()
            for (etype, _), rec in recs.items() if etype == entity_type]
    return (min(vals), max(vals)) if vals else (0.0, 1.0)


def build_map(records, pois, streets, geometry, title, co2_lo, co2_hi, spd_lo, spd_hi):
    m = folium.Map(location=[35.009, 135.76], zoom_start=14, tiles=TILES, attr=TILE_ATTR)

    folium.map.Marker([35.035, 135.735], icon=folium.DivIcon(html=(
        f'<div style="font-size:14pt;background:#fff;padding:4px 10px;'
        f'border:1px solid #333;border-radius:4px;"><b>{title}</b></div>'
    ))).add_to(m)

    co2_span = max(1.0, co2_hi - co2_lo)
    spd_span = max(0.01, spd_hi - spd_lo)

    poi_layer = folium.FeatureGroup(name="Pollution (POIs)").add_to(m)
    for p in pois:
        rec = records.get(("poi", p["id"]))
        if not rec:
            continue
        folium.Circle(
            location=[p["lat"], p["lon"]],
            radius=20 + min(100, rec["n_vehicles"] * 4),
            color=heat_color((rec["avg_co2"] - co2_lo) / co2_span),
            fill=True, fill_opacity=0.3, weight=1,
            popup=folium.Popup(
                f'<b>{p["name"]}</b><br>'
                f'vehicles: {rec["n_vehicles"]}<br>'
                f'CO2: {rec["avg_co2"]:.0f}<br>'
                f'NOx: {rec["avg_nox"]:.2f}<br>'
                f'noise: {rec["max_noise"]:.1f} dB',
                max_width=260),
        ).add_to(poi_layer)

    street_layer = folium.FeatureGroup(name="Traffic (streets)").add_to(m)
    for s in streets:
        rec = records.get(("street", s["id"]))
        polylines = geometry.get(s["id"])
        if not rec or not polylines:
            continue
        # Speed: fast = green, slow = red. heat_color's green end is 0, so invert.
        color = heat_color(1 - (rec["avg_speed"] - spd_lo) / spd_span)
        weight = 4 + min(10, rec["n_vehicles"] / 20)
        popup_html = (f'<b>{s["name"]}</b><br>'
                      f'vehicles: {rec["n_vehicles"]}<br>'
                      f'avg speed: {rec["avg_speed"] * 3.6:.1f} km/h')
        for way_pts in polylines:
            # OSM gives (lon, lat), Folium wants (lat, lon).
            # Each PolyLine needs its own Popup: sharing one breaks Folium's JS.
            folium.PolyLine(
                locations=[(lat, lon) for (lon, lat) in way_pts],
                color=color, weight=weight, opacity=0.75,
                popup=folium.Popup(popup_html, max_width=260),
            ).add_to(street_layer)

    folium.LayerControl(collapsed=False).add_to(m)
    return m


def assign_all_partitions(consumer, topics):
    """Explicitly assign every partition at OFFSET_BEGINNING (more reliable than subscribe)."""
    meta = consumer.list_topics(timeout=10.0)
    tps = []
    for topic in topics:
        tm = meta.topics.get(topic)
        if tm is None or tm.error is not None:
            print(f"  WARNING: topic {topic!r} unavailable")
            continue
        for pid in tm.partitions:
            tps.append(TopicPartition(topic, pid, OFFSET_BEGINNING))
    consumer.assign(tps)
    print(f"  Assigned {len(tps)} partitions at OFFSET_BEGINNING")
    return len(tps)


def drain(consumer, total_partitions, idle_timeout=5.0):
    """Yield (engine, record) until every partition hits EOF or we go idle."""
    eof = set()
    last = time.monotonic()
    while len(eof) < total_partitions:
        if time.monotonic() - last > idle_timeout:
            return
        msgs = consumer.consume(num_messages=500, timeout=1.0)
        if not msgs:
            continue
        last = time.monotonic()
        for msg in msgs:
            err = msg.error()
            if err is not None:
                if err.code() == KafkaError._PARTITION_EOF:
                    eof.add((msg.topic(), msg.partition()))
                else:
                    print(f"  Kafka error on {msg.topic()}[{msg.partition()}]: {err}")
                continue
            engine = TOPIC_TO_ENGINE.get(msg.topic())
            if engine is None:
                continue
            try:
                yield engine, json.loads(msg.value())
            except (ValueError, UnicodeDecodeError) as e:
                print(f"  bad JSON on {msg.topic()}[{msg.partition()}]@{msg.offset()}: {e}")


WRAPPER_HTML_FMT = """<!DOCTYPE html>
<html>
<head>
<title>Kyoto Mobility Stream Analytics</title>
<style>
  body {{ margin: 0; padding: 14px; font-family: system-ui, sans-serif; background: #f2f2f2; }}
  h1 {{ margin: 0 0 8px; color: #222; }}
  h2 {{ margin: 18px 0 6px; color: #444; }}
  .mapframe {{ width: 100%; height: 85vh; border: 1px solid #ccc; background: white; }}
  .note {{ color: #666; font-size: 13px; }}
</style>
</head>
<body>
<h1>Kyoto Mobility Stream Analytics</h1>
<div class="note">POIs: green = low CO2, red = high. Streets: red = slow, green = fast. Click any marker for metrics.</div>
<h2>Flink output</h2>
<iframe class="mapframe" src="map_flink.html?v={ts}"></iframe>
<h2>Spark output</h2>
<iframe class="mapframe" src="map_spark.html?v={ts}"></iframe>
</body>
</html>
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--interval", type=int, default=10)
    args = ap.parse_args()

    ents = json.loads(ENT_FILE.read_text(encoding="utf-8"))
    pois, streets = ents["pois"], ents["streets"]
    geometry = load_street_geometry(streets)

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": f"kyoto-consumer-{os.getpid()}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })
    topics = [t for ts in ENGINES.values() for t in ts]
    total_partitions = assign_all_partitions(consumer, topics)

    latest = defaultdict(dict)  # engine -> {(entity_type, entity_id): record}
    try:
        while True:
            print("Draining...")
            n = 0
            for engine, rec in drain(consumer, total_partitions):
                n += 1
                key = (rec["entity_type"], rec["entity_id"])
                prev = latest[engine].get(key)
                if prev is None or rec["window_end_ms"] > prev["window_end_ms"]:
                    latest[engine][key] = rec
            print(f"  Drained {n} records")
            for e in ENGINES:
                p = sum(1 for (etype, _) in latest[e] if etype == "poi")
                s = sum(1 for (etype, _) in latest[e] if etype == "street")
                print(f"  {e}: {p} POIs, {s} streets")

            co2_lo, co2_hi = minmax(latest, "poi", "avg_co2")
            spd_lo, spd_hi = minmax(latest, "street", "avg_speed")
            for engine in ENGINES:
                m = build_map(latest[engine], pois, streets, geometry,
                              f"{engine.capitalize()} output",
                              co2_lo, co2_hi, spd_lo, spd_hi)
                m.save(str(OUT_DIR / f"map_{engine}.html"))
            (OUT_DIR / "map.html").write_text(
                WRAPPER_HTML_FMT.format(ts=int(time.time())), encoding="utf-8")
            print(f"Wrote {OUT_DIR / 'map.html'} — open in a browser")

            if not args.live:
                break
            time.sleep(args.interval)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
