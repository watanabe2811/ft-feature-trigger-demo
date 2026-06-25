import json
import logging
import threading
from typing import Callable

from confluent_kafka import Consumer, KafkaError

from decision_service.config import DecisionServiceConfig

logger = logging.getLogger(__name__)


def make_consumer(config: DecisionServiceConfig) -> Consumer:
    return Consumer({
        "bootstrap.servers": config.kafka_bootstrap_servers,
        "group.id": config.kafka_consumer_group,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })


def start_consumer_thread(
    config: DecisionServiceConfig,
    on_message: Callable[[dict], None],
    stop_event: threading.Event,
) -> threading.Thread:
    def _loop():
        consumer = make_consumer(config)
        consumer.subscribe([config.kafka_topic_features])
        logger.info("Consumer subscribed to %s", config.kafka_topic_features)
        try:
            while not stop_event.is_set():
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Consumer error: %s", msg.error())
                    continue
                try:
                    payload = json.loads(msg.value().decode("utf-8"))
                    on_message(payload)
                except Exception as exc:
                    logger.error("Message processing error: %s", exc)
        finally:
            consumer.close()
            logger.info("Consumer closed")

    thread = threading.Thread(target=_loop, daemon=True, name="feature-consumer")
    thread.start()
    return thread
