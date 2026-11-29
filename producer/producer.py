"""
Replay a SUMO CSV into Kafka.

    python producer/producer.py --input Data/Raw/fcd.csv       --topic fcd       --speed 10x
    python producer/producer.py --input Data/Raw/emissions.csv --topic emissions --speed 10x

--speed: real | Nx (e.g. 10x) | max
"""
import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

BASE_DATE_MS = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)


def parse_speed(s):
    if s == "max":
        return float("inf")
    return 1.0 if s == "real" else float(s.rstrip("x"))


def to_num(v):
    try:
        return float(v)
    except ValueError:
        return v


ap = argparse.ArgumentParser()
ap.add_argument("--input", type=Path, required=True)
ap.add_argument("--topic", required=True)
ap.add_argument("--speed", type=parse_speed, default="10x")
ap.add_argument("--bootstrap", default="localhost:9092")
args = ap.parse_args()

p = Producer({
    "bootstrap.servers": args.bootstrap,
    "linger.ms": 50,
    "compression.type": "snappy",
    "queue.buffering.max.messages": 1_000_000,
})

print(f"Replaying {args.input.name} -> '{args.topic}' (speed={args.speed}x)")

wall_start = time.monotonic()
sent = 0
last_at = wall_start
last_sent = 0

try:
    with args.input.open(encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter=";"):
            timestep = float(row["timestep_time"])
            lag = wall_start + timestep / args.speed - time.monotonic()
            if lag > 0:
                time.sleep(lag)

            payload = {k: to_num(v) for k, v in row.items()}
            payload["event_time_ms"] = BASE_DATE_MS + int(timestep * 1000)
            p.produce(args.topic, key=row["vehicle_id"], value=json.dumps(payload, separators=(",", ":")))
            p.poll(0)

            sent += 1
            now = time.monotonic()
            if now - last_at >= 1.0:
                print(f"  {sent:>9d} rows ({(sent-last_sent)/(now-last_at):>7.0f}/s)")
                last_at, last_sent = now, sent
except KeyboardInterrupt:
    pass

p.flush(10)
wall = time.monotonic() - wall_start
print(f"Done. {sent} rows in {wall:.1f}s = {sent/wall:.0f} rows/s")
