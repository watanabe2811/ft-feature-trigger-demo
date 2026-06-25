import logging
import os
import time
from confluent_kafka.admin import AdminClient, NewTopic
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

TOPICS = [
    "ft-raw-events",
    "cust-features",
    "feature-decision",
    "feature-audit",
]


def create_topics(bootstrap_servers: str, topics: list[str], num_partitions: int = 3, replication_factor: int = 1) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=10).topics.keys())
    to_create = [
        NewTopic(t, num_partitions=num_partitions, replication_factor=replication_factor)
        for t in topics
        if t not in existing
    ]
    if not to_create:
        logger.info("All topics already exist")
        return
    results = admin.create_topics(to_create)
    for topic, future in results.items():
        try:
            future.result()
            logger.info("Created topic: %s", topic)
        except Exception as exc:
            logger.error("Failed to create topic %s: %s", topic, exc)
            raise


def wait_for_kafka(bootstrap_servers: str, retries: int = 12, delay: float = 5.0) -> None:
    for attempt in range(retries):
        try:
            admin = AdminClient({"bootstrap.servers": bootstrap_servers})
            admin.list_topics(timeout=5)
            logger.info("Kafka is ready")
            return
        except Exception:
            logger.info("Waiting for Kafka (%d/%d)...", attempt + 1, retries)
            time.sleep(delay)
    raise RuntimeError("Kafka did not become ready in time")


if __name__ == "__main__":
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    wait_for_kafka(servers)
    create_topics(servers, TOPICS)
