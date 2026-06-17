"""Kafka consumer for user signup events."""

from __future__ import annotations

import sys
import time
from typing import Callable

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from src.events import SignupEvent

TOPIC = "user-signup-events"
BOOTSTRAP_SERVERS = "localhost:9092"
GROUP_ID = "signup-welcome-service"


def create_consumer(max_retries: int = 30, retry_delay: float = 2.0) -> KafkaConsumer:
    """Create a Kafka consumer, waiting until the broker is reachable."""
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda payload: payload.decode("utf-8"),
            )
            consumer.bootstrap_connected()
            return consumer
        except NoBrokersAvailable as exc:
            last_error = exc
            print(
                f"[Consumer] Waiting for Kafka... attempt {attempt}/{max_retries}",
                file=sys.stderr,
            )
            time.sleep(retry_delay)

    raise RuntimeError("Kafka broker is not available") from last_error


def simulate_welcome_email(event: SignupEvent) -> None:
    """Simulate sending a welcome email to a newly registered user."""
    print("[Consumer] --- Welcome Email Simulation ---")
    print(f"[Consumer] To:      {event.email}")
    print(f"[Consumer] Subject: Welcome to our platform, {event.full_name}!")
    print(
        "[Consumer] Body:    Hi "
        f"{event.full_name}, thanks for signing up as @{event.username}. "
        "We are excited to have you on board."
    )
    print("[Consumer] Status:  Email queued successfully")
    print("[Consumer] ----------------------------------")


def display_user_information(event: SignupEvent) -> None:
    """Display received signup event details."""
    print("[Consumer] ===== User Signup Received =====")
    print(f"[Consumer] Event Type:     {event.event_type}")
    print(f"[Consumer] User ID:        {event.user_id}")
    print(f"[Consumer] Username:       {event.username}")
    print(f"[Consumer] Email:          {event.email}")
    print(f"[Consumer] Full Name:      {event.full_name}")
    print(f"[Consumer] Signup Source:  {event.signup_source}")
    print(f"[Consumer] Timestamp:      {event.timestamp}")
    print(f"[Consumer] Summary:        {event.summary()}")
    print("[Consumer] ================================")


def process_event(event: SignupEvent) -> None:
    display_user_information(event)
    simulate_welcome_email(event)


def consume(
    max_messages: int | None = None,
    on_event: Callable[[SignupEvent], None] = process_event,
) -> int:
    """Consume signup events from Kafka and process them."""
    consumer = create_consumer()
    processed = 0

    print(f"[Consumer] Listening on topic '{TOPIC}' (group: {GROUP_ID})")

    try:
        for message in consumer:
            event = SignupEvent.from_json(message.value)
            print(
                f"\n[Consumer] Message received | partition={message.partition} "
                f"offset={message.offset}"
            )
            on_event(event)
            processed += 1

            if max_messages is not None and processed >= max_messages:
                print(f"\n[Consumer] Processed {processed} message(s). Stopping.")
                break
    finally:
        consumer.close()

    return processed


if __name__ == "__main__":
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else None
    consume(max_messages=limit)
