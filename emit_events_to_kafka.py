"""
Replay generated streaming events from `output/streaming/events.json` into Kafka.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from confluent_kafka import Producer


BASE_DIR = Path(__file__).resolve().parent
STREAMING_PATH = BASE_DIR / "output" / "streaming" / "events.json"
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "pf_user_events"
EMIT_RATE_PER_SECOND = 0.0
EMIT_LIMIT = 0
LOOP_FOREVER = False


def delivery_report(error, message):
    if error is not None:
        print(f"Delivery failed for key={message.key()!r}: {error}")


def read_events(path: Path):
    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            payload = line.strip()
            if payload:
                yield json.loads(payload)


def emit_events(
    source_path: Path,
):
    producer = Producer({"bootstrap.servers": KAFKA_BROKER})
    delay_seconds = 0.0 if EMIT_RATE_PER_SECOND <= 0 else 1.0 / EMIT_RATE_PER_SECOND
    sent_count = 0

    try:
        while True:
            emitted_this_round = 0
            for event in read_events(source_path):
                if EMIT_LIMIT and sent_count >= EMIT_LIMIT:
                    return

                payload = json.dumps(event, ensure_ascii=False)
                key = str(event.get("event_id", "")).encode("utf-8") or None
                producer.produce(
                    topic=KAFKA_TOPIC,
                    key=key,
                    value=payload.encode("utf-8"),
                    on_delivery=delivery_report,
                )
                producer.poll(0)

                sent_count += 1
                emitted_this_round += 1
                print(
                    f"[{sent_count}] topic={KAFKA_TOPIC} event_id={event.get('event_id')} "
                    f"event_type={event.get('event_type')}",
                    flush=True,
                )

                if delay_seconds > 0:
                    time.sleep(delay_seconds)

            producer.flush()

            if not LOOP_FOREVER or emitted_this_round == 0:
                break
    finally:
        producer.flush()


def main():
    emit_events(source_path=STREAMING_PATH)


if __name__ == "__main__":
    main()
