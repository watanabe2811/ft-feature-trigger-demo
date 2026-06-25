from typing import Any
from pydantic import BaseModel


class FeatureVector(BaseModel):
    debit_customer: str
    amount: float
    ccy: str
    is_high_value: bool
    hour_of_day: int
    txn_count_1h: int
    txn_count_24h: int
    sum_amount_24h: float
    avg_amount_7d: float
    distinct_credit_customers_24h: int
    customer_segment: str


class DecisionPayload(BaseModel):
    entity_id: str
    rule_id: str
    offer_code: str
    channel: str = "PUSH"
    eval_ts: str
    jdm_version: int


class AuditRecord(BaseModel):
    entity_id: str
    matched: bool
    rule_id: str | None
    offer_code: str | None
    eval_ts: str
    jdm_version: int


class RuleInsert(BaseModel):
    rule_set: str
    jdm_json: dict[str, Any]
