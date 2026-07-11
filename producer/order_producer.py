"""
producer/order_producer.py
--------------------------
Simulates an e-commerce order system that publishes order events to Kafka.

Key Kafka concepts demonstrated:
  - KafkaProducer with JSON serialisation
  - Keyed messages  → orders for the same customer land on the same partition
  - Delivery callbacks (on_delivery)
  - flush() to guarantee delivery before exit
"""

import json
import random
import time
import uuid
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError

# Use a relative import so the project is runnable from the repo root
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from config.settings import BOOTSTRAP_SERVERS, TOPICS


PRODUCTS = [
    ("laptop",      1_200),
    ("headphones",    250),
    ("keyboard",       80),
    ("monitor",       400),
    ("mouse",          40),
    ("webcam",         90),
    ("desk_chair",    500),
    ("usb_hub",        30),
]

CUSTOMERS = [f"customer_{i:03d}" for i in range(1, 21)]   # 20 fake customers


# ── Serialiser ────────────────────────────────────────────────────────────────

def json_serializer(obj):
    """Encode a Python dict as UTF-8 JSON bytes."""
    return json.dumps(obj).encode("utf-8")


# ── Producer factory ──────────────────────────────────────────────────────────

def create_producer() -> KafkaProducer:
    """
    Build a KafkaProducer with sensible defaults for a learning project.

    Important settings:
      acks='all'          – wait for all in-sync replicas to acknowledge
      retries=3           – retry transient failures automatically
      linger_ms=10        – batch messages for up to 10 ms (higher throughput)
      compression_type    – snappy compresses batches before sending
    """
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=json_serializer,
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=10,
        compression_type="gzip",
    )


# ── Event builder ─────────────────────────────────────────────────────────────

def make_order(customer_id: str) -> dict:
    product, base_price = random.choice(PRODUCTS)
    qty = random.randint(1, 3)
    return {
        "order_id":    str(uuid.uuid4()),
        "customer_id": customer_id,
        "product":     product,
        "quantity":    qty,
        "unit_price":  base_price,
        "total":       base_price * qty,
        "status":      "CREATED",
        "timestamp":   datetime.utcnow().isoformat(),
    }


# ── Main loop ─────────────────────────────────────────────────────────────────

def main(num_orders: int = 20, delay_seconds: float = 0.5):
    producer = create_producer()
    topic    = TOPICS["orders"]

    print(f"[Producer] Connected. Sending {num_orders} orders to '{topic}' …\n")

    for i in range(num_orders):
        customer_id = random.choice(CUSTOMERS)
        order       = make_order(customer_id)

        # Key = customer_id  →  all orders for one customer go to the same partition.
        # This guarantees ordering per-customer downstream.
        future = producer.send(
            topic,
            key=customer_id,
            value=order,
        )

        # Block *this* message to show success/error immediately (for demo clarity).
        # In production you'd collect futures and check them in bulk.
        try:
            record_metadata = future.get(timeout=10)
            print(
                f"[{i+1:>3}/{num_orders}] ✓ order {order['order_id'][:8]}…  "
                f"customer={customer_id}  total=${order['total']:>6}  "
                f"partition={record_metadata.partition}  offset={record_metadata.offset}"
            )
        except KafkaError as e:
            print(f"[{i+1:>3}/{num_orders}] ✗ Failed to send: {e}")

        time.sleep(delay_seconds)

    # flush() blocks until all buffered messages are delivered.
    # Always call this before exiting so no messages are lost.
    producer.flush()
    producer.close()
    print("\n[Producer] Done. All messages delivered.")


if __name__ == "__main__":
    main()
