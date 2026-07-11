"""
consumer/order_consumer.py
--------------------------
Reads order events from Kafka, processes them, and forwards high-value
orders to a second topic (demo.alerts).

Key Kafka concepts demonstrated:
  - KafkaConsumer with consumer groups
  - auto_offset_reset='earliest' vs 'latest'
  - Manual vs automatic offset commits
  - Producing from inside a consumer (fan-out pattern)
  - Graceful shutdown on KeyboardInterrupt
"""

import json
import signal
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from config.settings import BOOTSTRAP_SERVERS, TOPICS, CONSUMER_GROUPS


HIGH_VALUE_THRESHOLD = 500   # orders above this get forwarded to alerts topic


# ── Serialisers / deserialisers ───────────────────────────────────────────────

def json_deserializer(data: bytes) -> dict:
    return json.loads(data.decode("utf-8"))

def json_serializer(obj: dict) -> bytes:
    return json.dumps(obj).encode("utf-8")


# ── Consumer factory ──────────────────────────────────────────────────────────

def create_consumer(group_id: str) -> KafkaConsumer:
    """
    Important settings explained:
      group_id            – consumers with the same group share partitions.
                            Scale horizontally by running more instances.
      auto_offset_reset   – 'earliest' replays all messages; 'latest' skips to now.
      enable_auto_commit  – False so WE control when offsets are committed.
                            This prevents message loss if the process crashes
                            before it has finished processing.
      max_poll_records    – limit messages per poll() call (backpressure).
    """
    return KafkaConsumer(
        TOPICS["orders"],
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        value_deserializer=json_deserializer,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        auto_offset_reset="earliest",
        enable_auto_commit=False,     # manual commits only
        max_poll_records=50,
    )


# ── Alert producer ────────────────────────────────────────────────────────────

def create_alert_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=json_serializer,
        acks="all",
    )


# ── Processing logic ──────────────────────────────────────────────────────────

def process_order(order: dict, alert_producer: KafkaProducer) -> str:
    """
    Simulate order processing.
    Returns a status string for logging.
    """
    total = order.get("total", 0)

    # Simulate enrichment: mark order as processed
    order["status"] = "PROCESSED"

    if total >= HIGH_VALUE_THRESHOLD:
        alert = {
            "type":        "HIGH_VALUE_ORDER",
            "order_id":    order["order_id"],
            "customer_id": order["customer_id"],
            "total":       total,
            "product":     order["product"],
            "timestamp":   order["timestamp"],
        }
        alert_producer.send(TOPICS["alerts"], value=alert)
        return f"PROCESSED  🚨 alert sent  total=${total}"

    return f"PROCESSED  total=${total}"


# ── Main poll loop ────────────────────────────────────────────────────────────

def main():
    group_id      = CONSUMER_GROUPS["order_processor"]
    consumer      = create_consumer(group_id)
    alert_producer = create_alert_producer()

    print(f"[Consumer] group='{group_id}' listening on '{TOPICS['orders']}' …")
    print("[Consumer] Press Ctrl-C to stop.\n")

    # Graceful shutdown flag
    running = True

    def _stop(sig, frame):
        nonlocal running
        print("\n[Consumer] Shutting down …")
        running = False

    signal.signal(signal.SIGINT,  _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        while running:
            # poll() blocks for up to 1 second waiting for messages.
            records = consumer.poll(timeout_ms=1_000)

            if not records:
                continue   # nothing arrived, loop back

            for topic_partition, messages in records.items():
                for msg in messages:
                    order = msg.value

                    result = process_order(order, alert_producer)

                    print(
                        f"  partition={msg.partition:>2}  offset={msg.offset:>6}  "
                        f"customer={msg.key:<14}  "
                        f"order={order['order_id'][:8]}…  {result}"
                    )

            # ── Manual offset commit ──────────────────────────────────────────
            # Commit AFTER processing the batch.
            # If the process dies before this line, Kafka will re-deliver the
            # same messages to the next consumer (at-least-once semantics).
            consumer.commit()

    finally:
        alert_producer.flush()
        alert_producer.close()
        consumer.close()
        print("[Consumer] Closed cleanly.")


if __name__ == "__main__":
    main()
