"""
admin/topics.py
---------------
Demonstrates the Kafka Admin API: create, list, and delete topics.

Run this once after `docker compose up` to pre-create the topics,
then start the consumer(s), then the producer.
"""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from config.settings import BOOTSTRAP_SERVERS, TOPICS


def get_admin() -> KafkaAdminClient:
    return KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id="kafka-demo-admin",
    )


def create_topics():
    admin = get_admin()

    topic_list = [
        NewTopic(
            name=TOPICS["orders"],
            num_partitions=3,       # 3 partitions → up to 3 parallel consumers
            replication_factor=1,   # 1 broker in our dev setup
        ),
        NewTopic(
            name=TOPICS["alerts"],
            num_partitions=1,
            replication_factor=1,
        ),
    ]

    try:
        admin.create_topics(new_topics=topic_list, validate_only=False)
        print("✓ Topics created:")
        for t in topic_list:
            print(f"    {t.name}  partitions={t.num_partitions}")
    except TopicAlreadyExistsError:
        print("Topics already exist — nothing to do.")
    finally:
        admin.close()


def list_topics():
    admin = get_admin()
    topics = admin.list_topics()
    print("Existing topics:")
    for t in sorted(topics):
        if not t.startswith("__"):   # skip internal __consumer_offsets etc.
            print(f"    {t}")
    admin.close()


def delete_topics():
    admin = get_admin()
    names = list(TOPICS.values())
    admin.delete_topics(names)
    print(f"Deleted: {names}")
    admin.close()


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "create"
    if cmd == "create":
        create_topics()
    elif cmd == "list":
        list_topics()
    elif cmd == "delete":
        delete_topics()
    else:
        print(f"Unknown command '{cmd}'. Use: create | list | delete")
