# Mini Final Demo — User Signup Event Pipeline

A small **event-driven application** built with **Apache Kafka**. It demonstrates how a user signup flows through a producer, Kafka topic, and consumer that displays user details and simulates a welcome email.

**Course:** Data-Study-06-17 (DAY 34) — Topic 9: Mini Final Demo  
**Repository:** [techguydev45/Mini-Final-Demo](https://github.com/techguydev45/Mini-Final-Demo)

## Architecture

```
┌─────────────┐     user-signup-events      ┌─────────────┐
│   Producer  │ ──────────────────────────► │    Kafka    │
│ (Signup API)│                             │    Topic    │
└─────────────┘                             └──────┬──────┘
                                                   │
                                                   ▼
                                            ┌─────────────┐
                                            │  Consumer   │
                                            │  - Display  │
                                            │  - Welcome  │
                                            │    Email    │
                                            └─────────────┘
```

## Features

- Create structured signup events (`SignupEvent`)
- Publish events to Kafka topic `user-signup-events`
- Consume events in a dedicated consumer group
- Display full user information on receipt
- Simulate welcome email processing
- Demo with **5 test users**

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (for Kafka)
- Python 3.10+

## Quick Start

### 1. Install dependencies

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
pip install -r requirements.txt
```

### 2. Start Kafka

```bash
docker compose up -d
```

Wait ~15 seconds for the broker to become healthy.

### 3. Run the full demo

```bash
python -m src.main
```

This starts the consumer, publishes 5 signup events, displays user info, and simulates welcome emails.

### Alternative commands

```bash
# Producer only
python -m src.producer

# Consumer only (process N messages)
python -m src.consumer 5

# Full demo with Docker lifecycle
python -m src.main --start-kafka --stop-kafka
```

### 4. Stop Kafka

```bash
docker compose down
```

## Project Structure

```
Mini-Final-Demo/
├── docker-compose.yml      # Kafka broker (KRaft mode)
├── requirements.txt        # Python dependencies
├── README.md
├── demo/
│   ├── DEMO_OUTPUT.txt     # Captured demo run output
│   └── SCREENSHOTS.md        # Screenshot guide for submission
└── src/
    ├── events.py           # SignupEvent model
    ├── producer.py         # Kafka producer
    ├── consumer.py         # Kafka consumer + welcome email
    └── main.py             # End-to-end demo orchestrator
```

## Signup Event Schema

| Field          | Type   | Description                    |
|----------------|--------|--------------------------------|
| `event_type`   | string | Always `USER_SIGNUP`           |
| `user_id`      | string | UUID                           |
| `username`     | string | Unique username                |
| `email`        | string | User email address             |
| `full_name`    | string | Display name                   |
| `signup_source`| string | e.g. web, mobile, referral     |
| `timestamp`    | string | ISO-8601 UTC timestamp         |

## Expected Outcome

Students can build a simple event-driven application that:

1. Creates signup events
2. Sends them through Kafka
3. Receives and processes them in a consumer
4. Displays user information
5. Simulates downstream actions (welcome email)

## Demo Screenshots

See [`demo/SCREENSHOTS.md`](demo/SCREENSHOTS.md) for capture instructions and [`demo/DEMO_OUTPUT.txt`](demo/DEMO_OUTPUT.txt) for sample terminal output.

## License

MIT
