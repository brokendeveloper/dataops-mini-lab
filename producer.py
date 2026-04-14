from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "airports_raw"
CHUNK_SIZE = 25
CHUNK_PAUSE = 5.0
RECORD_PAUSE = 0.15
AIRPORTS_PATH = Path("data/raw/airports.dat")

COLUMNS = [
    "airport_id", "name", "city", "country", "iata", "icao",
    "latitude", "longitude", "altitude", "timezone", "dst",
    "tz_database", "type", "source",
]


def parse_line(line: str) -> dict | None:
    parts = line.strip().split(",")
    if len(parts) < 14:
        return None
    return {col: parts[i].strip('"') for i, col in enumerate(COLUMNS)}


def main() -> None:
    if not AIRPORTS_PATH.exists():
        raise FileNotFoundError(
            f"{AIRPORTS_PATH} not found. "
            "Download from: https://raw.githubusercontent.com/jpatokal/openflights/master/data/airports.dat"
        )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    lines = AIRPORTS_PATH.read_text(encoding="utf-8").splitlines()
    records = [r for line in lines if (r := parse_line(line)) is not None]
    print(f"Total airports loaded: {len(records)}")

    chunk_number = 0
    for i in range(0, len(records), CHUNK_SIZE):
        chunk = records[i : i + CHUNK_SIZE]
        chunk_number += 1

        for position, record in enumerate(chunk, start=1):
            event = {
                **record,
                "event_time": datetime.now(timezone.utc).isoformat(),
                "chunk_number": chunk_number,
                "chunk_position": position,
            }
            producer.send(TOPIC, event)
            time.sleep(RECORD_PAUSE)

        producer.flush()
        print(f"Chunk {chunk_number} sent ({len(chunk)} records)")
        time.sleep(CHUNK_PAUSE)

    producer.close()
    print("Producer finished.")


if __name__ == "__main__":
    main()
