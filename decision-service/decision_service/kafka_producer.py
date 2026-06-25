import json
import logging
from datetime import datetime, timezone

from confluent_kafka import Producer

from decision_service.models import AuditRecord, DecisionPayload

logger = logging.getLogger(__name__)


def make_producer(bootstrap_servers: str) -> Producer:
    return Producer({"bootstrap.servers": bootstrap_servers})


def _delivery_report(err: object, msg: object) -> None:
    if err:
        logger.error("Delivery failed for %s: %s", msg.topic() if msg else "?", err)


def produce_decision(
    producer: Producer,
    topic: str,
    entity_id: str,
    rule_id: str,
    offer_code: str,
    jdm_version: int,
) -> None:
    payload = DecisionPayload(
        entity_id=entity_id,
        rule_id=rule_id,
        offer_code=offer_code,
        channel="PUSH",
        eval_ts=datetime.now(timezone.utc).isoformat(),
        jdm_version=jdm_version,
    )
    producer.produce(
        topic,
        key=entity_id.encode("utf-8"),
        value=payload.model_dump_json().encode("utf-8"),
        callback=_delivery_report,
    )
    producer.poll(0)


def produce_audit(
    producer: Producer,
    topic: str,
    entity_id: str,
    matched: bool,
    rule_id: str | None,
    offer_code: str | None,
    jdm_version: int,
) -> None:
    record = AuditRecord(
        entity_id=entity_id,
        matched=matched,
        rule_id=rule_id,
        offer_code=offer_code,
        eval_ts=datetime.now(timezone.utc).isoformat(),
        jdm_version=jdm_version,
    )
    producer.produce(
        topic,
        key=entity_id.encode("utf-8"),
        value=record.model_dump_json().encode("utf-8"),
        callback=_delivery_report,
    )
    producer.poll(0)
