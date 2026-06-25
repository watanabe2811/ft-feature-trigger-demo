import json
import logging
import threading
from dataclasses import dataclass

import zen

logger = logging.getLogger(__name__)

_decision_cache: dict[str, tuple[int, zen.ZenDecision]] = {}
_cache_lock = threading.Lock()


@dataclass
class EvalResult:
    matched: bool
    offer_code: str | None
    rule_id: str | None


def get_or_compile(rule_set: str, version: int, jdm_json: dict) -> zen.ZenDecision:
    """Return a cached ZenDecision, recompiling only when the version changes."""
    with _cache_lock:
        cached = _decision_cache.get(rule_set)
        if cached and cached[0] == version:
            return cached[1]
        engine = zen.ZenEngine()
        decision = engine.create_decision(json.dumps(jdm_json))
        _decision_cache[rule_set] = (version, decision)
        logger.info("Compiled decision rule_set=%s version=%d", rule_set, version)
        return decision


def load_decision(jdm_json: dict) -> zen.ZenDecision:
    """Compile a ZenDecision without caching (used for one-off / test evaluation)."""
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
