"""End-to-end demo for the User Signup Event Pipeline."""

from __future__ import annotations

import argparse
import subprocess
import sys
import threading
import time
from pathlib import Path

from src.consumer import consume
from src.events import SignupEvent
from src.producer import create_producer, publish_signup

ROOT = Path(__file__).resolve().parent.parent

DEMO_USERS = [
    SignupEvent.create("alice_j", "alice@example.com", "Alice Johnson", "web"),
    SignupEvent.create("bob_smith", "bob@example.com", "Bob Smith", "mobile"),
    SignupEvent.create("carol_d", "carol@example.com", "Carol Davis", "web"),
    SignupEvent.create("daniel_k", "daniel@example.com", "Daniel Kim", "referral"),
    SignupEvent.create("emma_w", "emma@example.com", "Emma Wilson", "web"),
]


def start_kafka() -> None:
    print("[Demo] Starting Kafka with Docker Compose...")
    subprocess.run(
        ["docker", "compose", "up", "-d"],
        cwd=ROOT,
        check=True,
    )
    print("[Demo] Kafka is starting. Waiting for broker health check...")


def stop_kafka() -> None:
    print("[Demo] Stopping Kafka...")
    subprocess.run(
        ["docker", "compose", "down"],
        cwd=ROOT,
        check=True,
    )


def run_producer_demo() -> None:
    print("\n[Demo] ===== Publishing Signup Events =====")
    producer = create_producer()
    try:
        for index, event in enumerate(DEMO_USERS, start=1):
            print(f"\n[Demo] Creating signup event {index}/{len(DEMO_USERS)}")
            print(f"[Demo] New user: {event.summary()}")
            publish_signup(producer, event)
            time.sleep(0.5)
    finally:
        producer.flush()
        producer.close()
    print("\n[Demo] All signup events published.")


def run_consumer_demo(expected_messages: int) -> None:
    print("\n[Demo] ===== Consuming Signup Events =====")
    processed = consume(max_messages=expected_messages)
    print(f"\n[Demo] Consumer finished. Total processed: {processed}")


def run_full_demo(start_docker: bool, stop_docker: bool) -> None:
    if start_docker:
        start_kafka()
        time.sleep(15)

    consumer_thread = threading.Thread(
        target=run_consumer_demo,
        args=(len(DEMO_USERS),),
        daemon=True,
    )
    consumer_thread.start()
    time.sleep(2)

    run_producer_demo()
    consumer_thread.join(timeout=60)

    if stop_docker:
        stop_kafka()

    print("\n[Demo] Pipeline demo completed successfully.")


def main() -> None:
    parser = argparse.ArgumentParser(description="User Signup Event Pipeline Demo")
    parser.add_argument(
        "--mode",
        choices=["full", "producer", "consumer"],
        default="full",
        help="Run full pipeline, producer only, or consumer only",
    )
    parser.add_argument(
        "--start-kafka",
        action="store_true",
        help="Start Kafka via Docker Compose before running",
    )
    parser.add_argument(
        "--stop-kafka",
        action="store_true",
        help="Stop Kafka via Docker Compose after running",
    )
    parser.add_argument(
        "--messages",
        type=int,
        default=len(DEMO_USERS),
        help="Number of messages for consumer-only mode",
    )
    args = parser.parse_args()

    if args.start_kafka:
        start_kafka()
        time.sleep(15)

    if args.mode == "producer":
        run_producer_demo()
    elif args.mode == "consumer":
        run_consumer_demo(args.messages)
    else:
        consumer_thread = threading.Thread(
            target=run_consumer_demo,
            args=(len(DEMO_USERS),),
            daemon=True,
        )
        consumer_thread.start()
        time.sleep(2)
        run_producer_demo()
        consumer_thread.join(timeout=60)
        print("\n[Demo] Pipeline demo completed successfully.")

    if args.stop_kafka:
        stop_kafka()


if __name__ == "__main__":
    main()
