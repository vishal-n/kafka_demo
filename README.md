# Kafka Python Demo

A hands-on project to learn Apache Kafka fundamentals through a simulated
**e-commerce order pipeline**.

```
[order_producer] ──→ demo.orders ──→ [order_consumer] ──→ demo.alerts ──→ [alert_consumer]
```

---

## What you'll learn

| Concept | Where it's shown |
|---|---|
| Topics & partitions | `admin/topics.py` |
| Keyed messages & partition routing | `producer/order_producer.py` |
| Producer acks, retries, batching | `producer/order_producer.py` |
| Consumer groups & offset management | `consumer/order_consumer.py` |
| Manual vs auto offset commit | `consumer/order_consumer.py` |
| Fan-out (multiple consumer groups) | `consumer/alert_consumer.py` |
| Admin API | `admin/topics.py` |

---

## Project structure

```
kafka-demo/
├── docker-compose.yml        # Kafka + Zookeeper + Kafka-UI
├── requirements.txt
├── config/
│   └── settings.py           # Shared constants (broker URL, topic names)
├── admin/
│   └── topics.py             # Create / list / delete topics
├── producer/
│   └── order_producer.py     # Publishes order events
└── consumer/
    ├── order_consumer.py     # Processes orders, forwards alerts
    └── alert_consumer.py     # Reads the alerts topic
```

---

## Quick start

### 1 — Start Kafka

```bash
docker compose up -d
```

Wait ~15 seconds for Kafka to be ready, then open the UI at  
**http://localhost:8080** (Kafka-UI — explore topics, messages, consumers).

### 2 — Install Python dependencies

```bash
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3 — Create topics

```bash
python admin/topics.py create
# demo.orders   (3 partitions)
# demo.alerts   (1 partition)
```

### 4 — Start the consumers (each in its own terminal)

```bash
# Terminal 2 — order processor
python consumer/order_consumer.py

# Terminal 3 — alert monitor
python consumer/alert_consumer.py
```

### 5 — Run the producer

```bash
# Terminal 4
python producer/order_producer.py
```

Watch messages flow through all three terminals in real time.

---

## Key concepts explained

### Topics & partitions

A **topic** is a named stream of records — think of it like a table in a
database but append-only and distributed.

Each topic is split into **partitions**. Partitions let Kafka scale:
- Messages in a partition are strictly ordered.
- Different partitions can be read in parallel by different consumers.

```
demo.orders
  partition 0: [msg0, msg3, msg6 …]
  partition 1: [msg1, msg4, msg7 …]
  partition 2: [msg2, msg5, msg8 …]
```

### Keyed messages

When a producer sends a message with a **key**, Kafka hashes the key to
decide which partition to use. Same key → same partition → guaranteed
ordering for that key.

In this demo, `key = customer_id`. All orders for `customer_042` always
land in the same partition, so the consumer sees them in arrival order.

### Consumer groups

Multiple consumers can share the work of reading a topic by joining the
same **consumer group**. Kafka assigns each partition to exactly one
consumer in the group.

```
demo.orders (3 partitions)
  → group "order-processor-group"
      consumer A  reads partition 0
      consumer B  reads partition 1
      consumer C  reads partition 2
```

Start a second instance of `order_consumer.py` and watch Kafka
**rebalance** — redistributing partitions automatically.

### Offset commits

Kafka tracks how far each consumer group has read via an **offset** —
the index of the last processed message per partition.

- `enable_auto_commit=True` — Kafka commits periodically (simple, but
  you can lose or duplicate messages on crash).
- `enable_auto_commit=False` — YOU call `consumer.commit()` after
  processing. Safer: at-least-once delivery.

### Fan-out

The `alert_consumer` uses a **different group ID** from `order_consumer`.
Both groups read `demo.alerts` independently from offset 0.
This is how Kafka enables multiple downstream services to consume the
same event without coordination.

---

## Experiments to try

1. **Scale consumers** — run two `order_consumer.py` instances and watch
   Kafka rebalance partitions between them.

2. **Replay messages** — stop a consumer, let the producer run, restart
   the consumer. It picks up from where it left off thanks to committed
   offsets.

3. **Reset offsets** — change `auto_offset_reset` to `'latest'` in the
   consumer and observe that old messages are skipped.

4. **Inspect via Kafka-UI** — browse http://localhost:8080 to see topic
   lag, partition leaders, and consumer group state graphically.

5. **Add a partition** — edit `admin/topics.py` to use 6 partitions,
   delete and recreate the topic, observe the difference in distribution.

---

## Teardown

```bash
docker compose down -v    # -v removes persistent volumes (clears all messages)
```
