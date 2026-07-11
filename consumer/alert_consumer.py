"""
consumer/alert_consumer.py
--------------------------
A *second* independent consumer group that reads only the alerts topic.

This shows how multiple consumer groups can independently read the same
Kafka topic — each group maintains its own offset cursor.

Key concept: fan-out
  Producer → demo.orders → order_consumer (group A)  →  demo.alerts → alert_consumer (group B)
"""

import json
import signal
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from kafka import KafkaConsumer
from config.settings import BOOTSTRAP_SERVERS, TOPICS, CONSUMER_GROUPS


def json_deserializer(data: bytes) -> dict:
    return json.loads(data.decode("utf-8"))


def main():
    group_id = CONSUMER_GROUPS["alert_monitor"]

    consumer = KafkaConsumer(
        TOPICS["alerts"],
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        value_deserializer=json_deserializer,
        auto_offset_reset="earliest",
        enable_auto_commit=True,    # auto-commit is fine for read-only alerting
    )

    print(f"[Alert Monitor] group='{group_id}' watching '{TOPICS['alerts']}' …")
    print("[Alert Monitor] Waiting for high-value order alerts. Press Ctrl-C to stop.\n")

    running = True

    def _stop(sig, frame):
        nonlocal running
        print("\n[Alert Monitor] Shutting down …")
        running = False

    signal.signal(signal.SIGINT,  _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        while running:
            records = consumer.poll(timeout_ms=1_000)
            for _, messages in records.items():
                for msg in messages:
                    alert = msg.value
                    print(
                        f"  🚨 ALERT  order={alert['order_id'][:8]}…  "
                        f"customer={alert['customer_id']}  "
                        f"product={alert['product']}  "
                        f"total=${alert['total']}"
                    )
    finally:
        consumer.close()
        print("[Alert Monitor] Closed cleanly.")


if __name__ == "__main__":
    main()
