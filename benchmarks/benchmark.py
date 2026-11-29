"""
Phase 8 — single-run benchmark harness.

Measures ONE (engine, metric) combination. Assumes the cluster is already
scaled to the desired worker count — that's the sweep driver's job.

Usage:
    python benchmarks/benchmark.py --engine flink --metric throughput
    python benchmarks/benchmark.py --engine spark --metric latency --use-test-files --speed 5

Writes a row to benchmarks/results.csv.
"""
import argparse
import csv
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from confluent_kafka import Consumer, TopicPartition

BASE = Path(__file__).resolve().parent.parent
RESULTS_CSV = BASE / "benchmarks" / "results.csv"

BASE_DATE_MS = 1767225600000  # 2026-01-01 UTC — must match the producer's constant

TOPICS = {
    "flink": {"pollution": "pollution-results",       "traffic": "traffic-results"},
    "spark": {"pollution": "pollution-results-spark", "traffic": "traffic-results-spark"},
}


# ---------- Infrastructure helpers ----------

def _docker_exec_kafka(args):
    subprocess.run(
        ["docker", "exec", "kafka", "/opt/bitnami/kafka/bin/kafka-topics.sh",
         "--bootstrap-server", "kafka:9094", *args],
        capture_output=True,
    )


def clear_topic(topic):
    """Delete + recreate a topic, resetting all partition offsets to 0."""
    _docker_exec_kafka(["--delete", "--topic", topic])
    time.sleep(2)
    _docker_exec_kafka(["--create", "--topic", topic,
                        "--partitions", "4", "--replication-factor", "1"])


def topic_total_offset(topic, bootstrap):
    """Sum of high watermarks across all partitions of a topic."""
    c = Consumer({"bootstrap.servers": bootstrap,
                  "group.id": f"bench-probe-{int(time.time()*1000)}",
                  "enable.auto.commit": False})
    meta = c.list_topics(timeout=5.0)
    tm = meta.topics.get(topic)
    if tm is None or tm.error is not None:
        c.close()
        return 0
    total = sum(c.get_watermark_offsets(TopicPartition(topic, p), timeout=5.0)[1]
                for p in tm.partitions)
    c.close()
    return total


def submit_job(engine):
    """Submit the engine's pipeline. For Flink the submitter exits on its own;
    for Spark the container stays alive, so return the Popen handle.
    Submission output goes to benchmarks/<engine>-submit.log so we can
    diagnose failures without polluting the benchmark output."""
    log_path = BASE / "benchmarks" / f"{engine}-submit.log"
    log = open(log_path, "a", encoding="utf-8")
    log.write(f"\n=== submit at {datetime.now(tz=timezone.utc).isoformat()} ===\n")
    log.flush()
    if engine == "flink":
        subprocess.run([
            "docker", "compose", "-f", str(BASE / "docker-compose.flink-app.yml"),
            "run", "--rm", "flink-app", "/app/pipeline.py",
        ], check=False, stdout=log, stderr=log)
        log.close()
        return None
    proc = subprocess.Popen([
        "docker", "compose", "-f", str(BASE / "docker-compose.spark-app.yml"),
        "run", "--rm", "--service-ports", "spark-app", "/app/pipeline.py",
    ], stdout=log, stderr=log)
    return proc


def cancel_jobs(engine):
    """Stop whatever's running for the given engine."""
    if engine == "flink":
        try:
            for job in requests.get("http://localhost:8091/jobs", timeout=5).json().get("jobs", []):
                if job["status"] == "RUNNING":
                    requests.patch(f"http://localhost:8091/jobs/{job['id']}?mode=cancel", timeout=5)
        except requests.RequestException:
            pass
    else:
        ps = subprocess.run(
            ["docker", "ps", "--filter", "name=spark-app", "--format", "{{.ID}}"],
            capture_output=True, text=True,
        )
        for cid in ps.stdout.strip().splitlines():
            subprocess.run(["docker", "kill", cid], capture_output=True)


def count_workers(engine):
    """How many worker/taskmanager containers are up right now."""
    name_glob = "spark-worker-" if engine == "spark" else "flink-taskmanager-"
    ps = subprocess.run(
        ["docker", "ps", "--filter", f"name={name_glob}", "--format", "{{.Names}}"],
        capture_output=True, text=True,
    )
    return len([n for n in ps.stdout.strip().splitlines() if n])


def run_producer(input_path, topic, speed, block=True):
    """Fire off the producer. Returns the Popen handle when block=False."""
    cmd = ["python", str(BASE / "producer" / "producer.py"),
           "--input", input_path, "--topic", topic, "--speed", speed]
    if block:
        subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return None
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


# ---------- Measurements ----------

def measure_throughput(engine, bootstrap, timeout_s=900):
    """Preloaded backlog is in `fcd` + `emissions`. Time from job start to no more output."""
    input_records = topic_total_offset("fcd", bootstrap) + topic_total_offset("emissions", bootstrap)
    if input_records == 0:
        raise RuntimeError("fcd/emissions are empty — preload Kafka before calling throughput")
    print(f"  input: {input_records} records to drain")

    out_topics = list(TOPICS[engine].values())
    t_start = time.monotonic()
    submit_job(engine)
    time.sleep(10)  # let the job come up

    last = 0
    stable_since = None
    while True:
        total = sum(topic_total_offset(t, bootstrap) for t in out_topics)
        if total != last:
            print(f"    {total} output records ({time.monotonic()-t_start:.0f}s elapsed)")
            last, stable_since = total, None
        elif total > 0:
            stable_since = stable_since or time.monotonic()
            if time.monotonic() - stable_since > 30:
                break
        if time.monotonic() - t_start > timeout_s:
            print("    timeout!")
            break
        time.sleep(5)

    duration = (time.monotonic() - t_start) - 30  # subtract the stability wait
    cancel_jobs(engine)
    return {"input_records": input_records, "output_records": last,
            "duration_s": round(duration, 1),
            "throughput_rps": round(input_records / duration, 1)}


def measure_latency(engine, bootstrap, speed, fcd_path, em_path, timeout_s=900):
    """Run producer at fixed rate, measure broker_ts − expected_wall_time of window close."""
    out_topics = list(TOPICS[engine].values())
    for t in ("fcd", "emissions", *out_topics):
        clear_topic(t)
    time.sleep(3)

    print(f"  submitting {engine} job...")
    spark_proc = submit_job(engine)
    time.sleep(10)

    c = Consumer({"bootstrap.servers": bootstrap,
                  "group.id": f"bench-latency-{int(time.time()*1000)}",
                  "auto.offset.reset": "earliest",
                  "enable.auto.commit": False})
    c.subscribe(out_topics)

    print(f"  producer at speed={speed}x in background")
    producer_wall_start_ms = time.time() * 1000
    speed_f = float(speed)
    producers = [run_producer(fcd_path, "fcd", f"{speed}x", block=False),
                 run_producer(em_path, "emissions", f"{speed}x", block=False)]

    latencies = []
    t_start = time.monotonic()

    def collect(deadline):
        while time.monotonic() < deadline:
            msgs = c.consume(num_messages=500, timeout=1.0)
            if not msgs:
                continue
            for msg in msgs:
                if msg.error():
                    continue
                broker_ts_ms = msg.timestamp()[1]
                rec = json.loads(msg.value())
                sim_elapsed_ms = rec["window_end_ms"] - BASE_DATE_MS
                expected_ms = producer_wall_start_ms + sim_elapsed_ms / speed_f
                latencies.append(broker_ts_ms - expected_ms)

    while any(p.poll() is None for p in producers):
        if time.monotonic() - t_start > timeout_s:
            print("    timeout!")
            for p in producers:
                p.terminate()
            break
        collect(time.monotonic() + 2)
    # Grace period for final windows to flush
    print("  producers done, waiting 20s for tail windows...")
    collect(time.monotonic() + 20)

    c.close()
    cancel_jobs(engine)

    if not latencies:
        return {"n": 0, "p50_ms": None, "p95_ms": None, "max_ms": None, "min_ms": None}
    s = sorted(latencies)
    return {"n": len(s),
            "p50_ms": round(s[len(s) // 2], 1),
            "p95_ms": round(s[int(len(s) * 0.95)], 1),
            "max_ms": round(max(s), 1),
            "min_ms": round(min(s), 1)}


# ---------- CSV output ----------

def append_csv(row):
    RESULTS_CSV.parent.mkdir(parents=True, exist_ok=True)
    exists = RESULTS_CSV.exists()
    with open(RESULTS_CSV, "a", newline="", encoding="utf-8") as f:
        fieldnames = ["timestamp", "engine", "workers", "metric", "use_test_files", "speed",
                      "input_records", "output_records", "duration_s", "throughput_rps",
                      "n", "p50_ms", "p95_ms", "max_ms", "min_ms"]
        w = csv.DictWriter(f, fieldnames=fieldnames)
        if not exists:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in fieldnames})


# ---------- Entrypoint ----------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", choices=["flink", "spark"], required=True)
    ap.add_argument("--metric", choices=["throughput", "latency"], required=True)
    ap.add_argument("--speed", default="5", help="producer speed factor for latency runs")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--use-test-files", action="store_true",
                    help="use fcd_test.csv / emissions_test.csv (10 min) instead of the full hour")
    args = ap.parse_args()

    workers = count_workers(args.engine)
    print(f"=== {args.engine} / {args.metric} / workers={workers} / "
          f"test-files={args.use_test_files} ===")

    cancel_jobs("flink")
    cancel_jobs("spark")
    time.sleep(3)

    raw = BASE / "Data" / "Raw"
    suffix = "_test" if args.use_test_files else ""
    fcd = str(raw / f"fcd{suffix}.csv")
    em = str(raw / f"emissions{suffix}.csv")

    if args.metric == "throughput":
        for t in list(TOPICS[args.engine].values()):
            clear_topic(t)
        for t in ("fcd", "emissions"):
            clear_topic(t)
        time.sleep(3)
        print("  preloading Kafka at max speed...")
        run_producer(fcd, "fcd", "max")
        run_producer(em, "emissions", "max")
        result = measure_throughput(args.engine, args.bootstrap)
    else:
        result = measure_latency(args.engine, args.bootstrap, args.speed, fcd, em)

    row = {"timestamp": datetime.now(tz=timezone.utc).isoformat(),
           "engine": args.engine, "workers": workers,
           "metric": args.metric, "use_test_files": args.use_test_files,
           **({"speed": args.speed} if args.metric == "latency" else {}),
           **result}
    print("Result:", row)
    append_csv(row)


if __name__ == "__main__":
    main()
