import json
import logging
import os
import threading
from typing import Callable

from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)


def make_consumer(bootstrap_servers: str, topic: str, group_id: str = "lms-mock") -> Consumer:
    c = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    c.subscribe([topic])
    return c


def start_consumer_thread(
    bootstrap_servers: str,
    topic: str,
    on_message: Callable[[dict], None],
    stop_event: threading.Event,
) -> threading.Thread:
    def _loop():
        consumer = make_consumer(bootstrap_servers, topic)
        logger.info("LMS consumer subscribed to %s", topic)
        try:
            while not stop_event.is_set():
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("LMS consumer error: %s", msg.error())
                    continue
                try:
                    payload = json.loads(msg.value().decode("utf-8"))
                    on_message(payload)
                except Exception as exc:
                    logger.error("LMS message processing error: %s", exc)
        finally:
            consumer.close()

    thread = threading.Thread(target=_loop, daemon=True, name="lms-consumer")
    thread.start()
    return thread
