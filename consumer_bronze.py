from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC = "airports_raw"
GROUP_ID = "bronze-consumer"
WINDOW_SECONDS = 30
BRONZE_BASE = Path("data/bronze/airports")


def write_parquet(records: list[dict], ingestion_dt: datetime) -> Path:
    date_str = ingestion_dt.strftime("%Y-%m-%d")
    hour_str = ingestion_dt.strftime("%H")
    output_dir = (
        BRONZE_BASE
        / f"ingestion_date={date_str}"
        / f"ingestion_hour={hour_str}"
    )
    output_dir.mkdir(parents=True, exist_ok=True)

    ts = ingestion_dt.strftime("%Y%m%d_%H%M%S")
    output_path = output_dir / f"airports_{ts}.parquet"

    df = pd.DataFrame(records)
    df["ingestion_date"] = date_str
    df["ingestion_hour"] = hour_str
    df.to_parquet(output_path, index=False)

    return output_path


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"Consumer started. Collecting micro-batches of {WINDOW_SECONDS}s...")

    while True:
        batch: list[dict] = []
        window_start = time.time()

        while time.time() - window_start < WINDOW_SECONDS:
            records = consumer.poll(timeout_ms=1000)
            for _, messages in records.items():
                for msg in messages:
                    batch.append(msg.value)

        if batch:
            ingestion_dt = datetime.now(timezone.utc)
            path = write_parquet(batch, ingestion_dt)
            consumer.commit()
            print(f"Bronze written: {path} ({len(batch)} records)")
        else:
            print("No records in this window. Waiting...")


if __name__ == "__main__":
    main()
