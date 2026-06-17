# Demo Screenshots Guide

Use these steps to capture screenshots for your project submission.

## Screenshot 1 — Kafka Running

**Command:**
```bash
docker compose up -d
docker ps
```

**What to capture:** Terminal showing the `mini-demo-kafka` container in `Up` / `healthy` state.

---

## Screenshot 2 — Producer Publishing Events

**Command:**
```bash
python -m src.producer
```

**What to capture:** Terminal output showing signup events published with `user_id`, `partition`, and `offset`.

---

## Screenshot 3 — Consumer Processing Events

**Command:**
```bash
python -m src.consumer 5
```

(Run the producer in another terminal first, or run the full demo.)

**What to capture:** Terminal showing:
- User information display block
- Welcome email simulation block

---

## Screenshot 4 — Full Pipeline Demo

**Command:**
```bash
python -m src.main
```

**What to capture:** Full end-to-end run showing producer publishing 5 users and consumer processing each with welcome emails.

---

## Screenshot 5 — Multiple Users Test

**What to capture:** The section of output listing all 5 demo users:
- Alice Johnson
- Bob Smith
- Carol Davis
- Daniel Kim
- Emma Wilson

Refer to `DEMO_OUTPUT.txt` for the expected output format.
