import json
import logging
from dataclasses import dataclass

import zen

logger = logging.getLogger(__name__)


@dataclass
class EvalResult:
    matched: bool
    offer_code: str | None
    rule_id: str | None


def load_decision(jdm_json: dict) -> zen.ZenDecision:
    engine = zen.ZenEngine()
    return engine.create_decision(json.dumps(jdm_json))


def evaluate(decision: zen.ZenDecision, context: dict) -> EvalResult:
    try:
        raw = decision.evaluate(context)
        result = raw.get("result", {})
        if result.get("offer_code"):
            return EvalResult(
                matched=True,
                offer_code=result["offer_code"],
                rule_id=result.get("rule_id"),
            )
        return EvalResult(matched=False, offer_code=None, rule_id=None)
    except Exception as exc:
        logger.error("ZenEngine evaluation error: %s", exc)
        raise
