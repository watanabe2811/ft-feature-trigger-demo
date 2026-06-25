import json
import logging
import threading
from contextlib import asynccontextmanager
from typing import Any

from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException

from decision_service.config import DecisionServiceConfig
from decision_service.db import (
    get_connection,
    insert_rule_version,
    load_active_rules,
    start_rule_reload_thread,
)
from decision_service.engine import evaluate, get_or_compile, load_decision
from decision_service.kafka_consumer import start_consumer_thread
from decision_service.kafka_producer import make_producer, produce_audit, produce_decision
from decision_service.metrics import get_metrics, increment
from decision_service.models import FeatureVector, RuleInsert

logger = logging.getLogger(__name__)

_config = DecisionServiceConfig()
_rules: dict[str, dict] = {}
_rules_lock = threading.Lock()
_stop_event = threading.Event()
_producer: Producer | None = None


def _on_rules_reload(new_rules: dict[str, dict]) -> None:
    with _rules_lock:
        _rules.clear()
        _rules.update(new_rules)
    logger.info("Rules reloaded: %s", list(new_rules.keys()))


def _process_feature_message(payload: dict) -> None:
    entity_id = payload.get("debit_customer", "unknown")
    with _rules_lock:
        current_rules = dict(_rules)

    for rule_set, rule_data in current_rules.items():
        jdm_version = rule_data["version"]
        decision_obj = get_or_compile(rule_set, jdm_version, rule_data["jdm_json"])
        result = evaluate(decision_obj, payload)

        if result.matched:
            produce_decision(
                _producer,
                _config.kafka_topic_decision,
                entity_id,
                result.rule_id or rule_set,
                result.offer_code,
                jdm_version,
            )
            increment("rules_fired")
            logger.info("Rule %s fired for %s → %s", rule_set, entity_id, result.offer_code)

        produce_audit(
            _producer,
            _config.kafka_topic_audit,
            entity_id,
            result.matched,
            result.rule_id,
            result.offer_code,
            jdm_version,
        )

    _producer.poll(0)
    increment("messages_processed")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _producer
    _producer = make_producer(_config.kafka_bootstrap_servers)

    conn = get_connection(_config)
    initial_rules = load_active_rules(conn)
    conn.close()
    _on_rules_reload(initial_rules)

    start_rule_reload_thread(_config, _on_rules_reload, _stop_event)
    start_consumer_thread(_config, _process_feature_message, _stop_event)

    logger.info("Decision service started")
    yield

    _stop_event.set()
    if _producer:
        _producer.flush()
    logger.info("Decision service shutting down")


app = FastAPI(title="Decision Service", lifespan=lifespan)


@app.post("/evaluate")
def evaluate_sync(feature_vector: FeatureVector) -> dict:
    """Synchronous evaluation for testing — evaluates all active rules."""
    payload = feature_vector.model_dump()
    results = []
    with _rules_lock:
        current_rules = dict(_rules)

    for rule_set, rule_data in current_rules.items():
        decision_obj = get_or_compile(rule_set, rule_data["version"], rule_data["jdm_json"])
        result = evaluate(decision_obj, payload)
        results.append({
            "rule_set": rule_set,
            "matched": result.matched,
            "offer_code": result.offer_code,
            "rule_id": result.rule_id,
            "jdm_version": rule_data["version"],
        })

    return {"entity_id": feature_vector.debit_customer, "results": results}


@app.get("/rules")
def get_rules() -> dict:
    """List all active rule sets."""
    with _rules_lock:
        return {
            rule_set: {"version": data["version"]}
            for rule_set, data in _rules.items()
        }


@app.post("/rules", status_code=201)
def create_rule(rule_insert: RuleInsert) -> dict:
    """Insert a new JDM version for a rule set (deactivates the previous active version)."""
    conn = get_connection(_config)
    try:
        new_version = insert_rule_version(conn, rule_insert.rule_set, rule_insert.jdm_json)
        new_rules = load_active_rules(conn)
        _on_rules_reload(new_rules)
    finally:
        conn.close()
    return {"rule_set": rule_insert.rule_set, "version": new_version}


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> dict:
    return get_metrics()
