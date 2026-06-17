"""Kafka producer for user signup events."""

from __future__ import annotations

import json
import sys
import time
from typing import Iterable

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from src.events import SignupEvent

TOPIC = "user-signup-events"
BOOTSTRAP_SERVERS = "localhost:9092"


def create_producer(max_retries: int = 30, retry_delay: float = 2.0) -> KafkaProducer:
    """Create a Kafka producer, waiting until the broker is reachable."""
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda key: key.encode("utf-8") if key else None,
                acks="all",
                retries=3,
            )
            producer.bootstrap_connected()
            return producer
        except NoBrokersAvailable as exc:
            last_error = exc
            print(
                f"[Producer] Waiting for Kafka... attempt {attempt}/{max_retries}",
                file=sys.stderr,
            )
            time.sleep(retry_delay)

    raise RuntimeError("Kafka broker is not available") from last_error


def publish_signup(producer: KafkaProducer, event: SignupEvent) -> None:
    """Send a signup event to Kafka."""
    future = producer.send(
        TOPIC,
        key=event.user_id,
        value=json.loads(event.to_json()),
    )
    record = future.get(timeout=10)
    print(
        f"[Producer] Published signup event | user_id={event.user_id} "
        f"partition={record.partition} offset={record.offset}"
    )


def publish_many(events: Iterable[SignupEvent]) -> None:
    producer = create_producer()
    try:
        for event in events:
            publish_signup(producer, event)
            time.sleep(0.3)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    demo_users = [
        SignupEvent.create("alice_j", "alice@example.com", "Alice Johnson"),
        SignupEvent.create("bob_smith", "bob@example.com", "Bob Smith", "mobile"),
    ]
    publish_many(demo_users)
