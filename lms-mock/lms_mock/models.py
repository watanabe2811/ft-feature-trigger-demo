from pydantic import BaseModel


class Notification(BaseModel):
    entity_id: str
    rule_id: str
    offer_code: str
    channel: str
    eval_ts: str
    jdm_version: int
