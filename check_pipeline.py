import json
import os
import subprocess
import time
from datetime import datetime, timezone
from urllib.error import URLError
from urllib.request import urlopen

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "nyc_taxi_trips")
CONNECT_URL = os.getenv("CONNECT_URL", "http://localhost:8083")
API_URL = os.getenv("API_BASE_URL", "http://localhost:8000")


def run_cmd(cmd: list[str], timeout: int = 30) -> tuple[int, str, float]:
    start = time.perf_counter()
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        elapsed_ms = (time.perf_counter() - start) * 1000
        output = (proc.stdout or proc.stderr or "").strip()
        return proc.returncode, output, elapsed_ms
    except subprocess.TimeoutExpired:
        elapsed_ms = (time.perf_counter() - start) * 1000
        return 124, f"Timed out after {timeout}s", elapsed_ms


def http_get_status(url: str, timeout: int = 10) -> tuple[bool, float, str]:
    start = time.perf_counter()
    try:
        with urlopen(url, timeout=timeout) as resp:
            elapsed_ms = (time.perf_counter() - start) * 1000
            return True, elapsed_ms, ""
    except (URLError, TimeoutError) as exc:
        elapsed_ms = (time.perf_counter() - start) * 1000
        return False, elapsed_ms, str(exc)


def http_get_json(url: str, timeout: int = 10) -> tuple[bool, object, float]:
    start = time.perf_counter()
    try:
        with urlopen(url, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            elapsed_ms = (time.perf_counter() - start) * 1000
            return True, payload, elapsed_ms
    except (URLError, TimeoutError, json.JSONDecodeError) as exc:
        elapsed_ms = (time.perf_counter() - start) * 1000
        return False, str(exc), elapsed_ms


def check_kafka() -> None:
    print("\n--- 1. KAFKA ---")
    rc, out, ms = run_cmd([
        "docker", "exec", "kafka-1",
        "/opt/kafka/bin/kafka-run-class.sh", "kafka.tools.GetOffsetShell",
        "--broker-list", "kafka-1:9092",
        "--topic", KAFKA_TOPIC,
    ])
    if rc == 0 and out:
        total_msgs = 0
        for line in out.splitlines():
            parts = line.strip().split(":")
            if len(parts) >= 3 and parts[-1].isdigit():
                total_msgs += int(parts[-1])
        print(f"[OK] Topic '{KAFKA_TOPIC}' reachable ({ms:.1f} ms) | Total log end offsets: {total_msgs}")
    else:
        print(f"[FAIL] Kafka offset check failed ({ms:.1f} ms): {out}")

    rc_m, out_m, ms_m = run_cmd([
        "docker", "exec", "kafka-1",
        "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server", "kafka-1:9092",
        "--topic", KAFKA_TOPIC,
        "--max-messages", "1",
        "--timeout-ms", "5000",
    ], timeout=15)
    if rc_m == 0 and out_m:
        try:
            sample = json.loads(out_m.splitlines()[-1])
            produced_at = sample.get("produced_at_ms")
            if produced_at is not None:
                now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
                lag_s = (now_ms - int(produced_at)) / 1000.0
                print(f"[INFO] Sample message age / consumer lag: {lag_s:.2f}s ({ms_m:.1f} ms)")
            else:
                print(f"[INFO] Sample message received ({ms_m:.1f} ms) (add 'produced_at_ms' in producer.py for exact lag)")
        except json.JSONDecodeError:
            print(f"[INFO] Sample message received ({ms_m:.1f} ms)")


def check_hadoop_connect() -> None:
    print("\n--- 2. KAFKA CONNECT -> HADOOP (HDFS) ---")
    ok, data, ms = http_get_json(f"{CONNECT_URL}/connectors/nyc-taxi-hdfs-sink/status")
    if ok and isinstance(data, dict):
        conn_state = data.get("connector", {}).get("state", "UNKNOWN")
        tasks = [t.get("state", "UNKNOWN") for t in data.get("tasks", [])]
        print(f"[INFO] Connector state: {conn_state} | Tasks: {tasks} ({ms:.1f} ms)")
    else:
        print(f"[FAIL] Could not query Kafka Connect status ({ms:.1f} ms): {data}")

    rc, out, hdfs_ms = run_cmd(["docker", "exec", "namenode", "hdfs", "dfs", "-ls", "-R", "/data/nyc_taxi"])
    if rc == 0:
        files = [line for line in out.splitlines() if line.strip() and not line.startswith("Found")]
        print(f"[OK] HDFS /data/nyc_taxi accessible ({hdfs_ms:.1f} ms) | Entries found: {len(files)}")
    else:
        print(f"[WARN] HDFS /data/nyc_taxi check ({hdfs_ms:.1f} ms): {out}")


def check_hive() -> None:
    print("\n--- 3. HIVE (READING FROM HADOOP) ---")
    rc, out, ms = run_cmd([
        "docker", "exec", "hiveserver2",
        "beeline", "-u", "jdbc:hive2://localhost:10000",
        "--showHeader=false", "--outputformat=tsv",
        "-e", "SELECT COUNT(*) FROM nyc_taxi_db.yellow_trips_raw;",
    ], timeout=45)
    if rc == 0:
        lines = [ln.strip() for ln in out.splitlines() if ln.strip().isdigit()]
        count_val = lines[-1] if lines else out
        print(f"[OK] Hive query succeeded ({ms:.1f} ms) | yellow_trips_raw rows: {count_val}")
    else:
        print(f"[FAIL] Hive query failed ({ms:.1f} ms): {out}")


def check_spark() -> None:
    print("\n--- 4. SPARK (READING HDFS JSON) ---")
    ok, ui_ms, error = http_get_status("http://localhost:8080")
    if ok:
        print(f"[OK] Spark Master Web UI reachable at :8080 ({ui_ms:.1f} ms)")
    else:
        print(f"[INFO] Spark Master Web UI :8080 not reachable (start with --profile analytics if needed): {error} ({ui_ms:.1f} ms)")

    rc, out, sp_ms = run_cmd([
        "docker", "exec", "spark",
        "/opt/spark/bin/spark-sql",
        "--master", "spark://spark:7077",
        "-e", "SELECT COUNT(*) FROM json.`hdfs://namenode:9000/data/nyc_taxi/topics/nyc_taxi_trips`;",
    ], timeout=60)
    if rc == 0:
        lines = [ln.strip() for ln in out.splitlines() if ln.strip().isdigit()]
        count_val = lines[-1] if lines else out
        print(f"[OK] Spark read from HDFS succeeded ({sp_ms:.1f} ms) | Rows: {count_val}")
    else:
        print(f"[INFO] Spark HDFS JSON check skipped or failed ({sp_ms:.1f} ms) — start the analytics profile and check HDFS readiness: {out}")


def check_api_and_latency() -> None:
    print("\n--- 5. FASTAPI & QUERY LATENCY ---")
    endpoints = [
        "/health",
        "/api/kpis",
        "/api/top-zones?limit=5",
        "/api/january-trends",
    ]
    for ep in endpoints:
        ok, payload, ms = http_get_json(f"{API_URL}{ep}")
        if ok:
            print(f"[OK] GET {ep} -> {ms:.1f} ms | Response: {payload}")
        else:
            print(f"[FAIL] GET {ep} -> {ms:.1f} ms | Error: {payload}")


def main() -> None:
    total_start = time.perf_counter()
    print(f"NYC Taxi Platform Diagnostics — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    check_kafka()
    check_hadoop_connect()
    check_hive()
    check_spark()
    check_api_and_latency()
    total_s = time.perf_counter() - total_start
    print(f"\nCompleted full diagnostic run in {total_s:.2f}s.")


if __name__ == "__main__":
    main()