import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.serializer import Serializer

load_dotenv()

BOOTSTRAP_SERVERS = [
    s.strip()
    for s in os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:19092,localhost:29092,localhost:39092"
    ).split(",")
    if s.strip()
]
TOPIC = os.getenv("KAFKA_TOPIC", "nyc_taxi_trips")
PARQUET_PATH = Path(os.getenv("PARQUET_PATH", "database/yellow_tripdata_2024-01.parquet"))
INTERVAL_SECONDS = float(os.getenv("PRODUCE_INTERVAL", "0.5"))


class Utf8StringSerializer(Serializer):
    def serialize(self, key, value):
        if value is None:
            return None
        return str(value).encode("utf-8")


class JsonUtf8Serializer(Serializer):
    def serialize(self, key, value):
        if value is None:
            return None
        return json.dumps(value, ensure_ascii=False).encode("utf-8")


def normalize_value(val):
    if pd.isna(val):
        return None
    if isinstance(val, (pd.Timestamp, datetime)):
        if val.tzinfo is None:
            val = val.replace(tzinfo=timezone.utc)
        return val.isoformat()
    if hasattr(val, "item"):
        return val.item()
    return val


def main() -> None:
    if not PARQUET_PATH.exists():
        raise FileNotFoundError(f"Parquet file not found: {PARQUET_PATH.resolve()}")

    df = pd.read_parquet(PARQUET_PATH)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=Utf8StringSerializer(),
        value_serializer=JsonUtf8Serializer(),
        request_timeout_ms=20000,
        metadata_max_age_ms=30000,
        acks="all",
        retries=3,
    )

    print(f"Streaming {len(df)} rows from {PARQUET_PATH} to '{TOPIC}' every {INTERVAL_SECONDS}s...")
    sent = 0

    try:
        for idx, row in df.iterrows():
            payload = {col: normalize_value(row[col]) for col in df.columns}
            key = str(payload["PULocationID"]) if payload.get("PULocationID") is not None else str(idx)

            producer.send(TOPIC, key=key, value=payload)
            sent += 1

            if sent % 50 == 0:
                producer.flush()
                print(f"Sent {sent}/{len(df)} messages")

            time.sleep(INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print(f"\nStopped by user after {sent} messages.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()