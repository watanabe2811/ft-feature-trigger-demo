import logging
import time
from decimal import Decimal
from typing import Protocol

logger = logging.getLogger(__name__)

# Window durations in seconds
_WINDOW_1H = 3600
_WINDOW_24H = 86_400
_WINDOW_7D = 604_800


class RedisClientProtocol(Protocol):
    def zadd(self, name: str, mapping: dict) -> None: ...
    def zrangebyscore(self, name: str, min: float, max: float) -> list: ...
    def zremrangebyscore(self, name: str, min: float, max: float) -> None: ...
    def pfadd(self, name: str, *values: str) -> int: ...
    def pfcount(self, *names: str) -> int: ...
    def expire(self, name: str, seconds: int) -> None: ...


def _now_ms() -> float:
    return time.time() * 1000


def _epoch_ms(ts_value) -> float:
    """Convert various timestamp types to epoch milliseconds."""
    if hasattr(ts_value, "timestamp"):
        return ts_value.timestamp() * 1000
    return float(ts_value)


def update_windows(rows: list[dict], redis_client: RedisClientProtocol) -> None:
    """Update Redis sorted-set state for each FT event row in the micro-batch."""
    for row in rows:
        customer = row["debit_customer"]
        ts_ms = _epoch_ms(row["f3_time"])
        amount = float(row["amount"])
        credit = row["credit_customer"]

        txn_key = f"txn:{customer}:ts"
        amt_key = f"amt:{customer}:ts"
        hll_key = f"hll:{customer}:24h"

        redis_client.zadd(txn_key, {f"{ts_ms}:{row['ft_id']}": ts_ms})
        redis_client.zadd(amt_key, {f"{ts_ms}:{row['ft_id']}:{amount}": ts_ms})
        redis_client.pfadd(hll_key, credit)
        redis_client.expire(txn_key, _WINDOW_7D + 3600)
        redis_client.expire(amt_key, _WINDOW_7D + 3600)
        redis_client.expire(hll_key, _WINDOW_24H + 3600)

        # Prune entries older than 7 days
        cutoff_7d = ts_ms - _WINDOW_7D * 1000
        redis_client.zremrangebyscore(txn_key, "-inf", cutoff_7d)
        redis_client.zremrangebyscore(amt_key, "-inf", cutoff_7d)


def fetch_windows(customer: str, redis_client: RedisClientProtocol) -> dict:
    """Return current windowed aggregate values for a customer from Redis."""
    now_ms = _now_ms()
    txn_key = f"txn:{customer}:ts"
    amt_key = f"amt:{customer}:ts"
    hll_key = f"hll:{customer}:24h"

    cutoff_1h = now_ms - _WINDOW_1H * 1000
    cutoff_24h = now_ms - _WINDOW_24H * 1000
    cutoff_7d = now_ms - _WINDOW_7D * 1000

    txn_1h = redis_client.zrangebyscore(txn_key, cutoff_1h, "+inf")
    txn_24h = redis_client.zrangebyscore(txn_key, cutoff_24h, "+inf")
    amt_entries_24h = redis_client.zrangebyscore(amt_key, cutoff_24h, "+inf")
    amt_entries_7d = redis_client.zrangebyscore(amt_key, cutoff_7d, "+inf")
    distinct_24h = redis_client.pfcount(hll_key)

    sum_amount_24h = _sum_from_entries(amt_entries_24h)
    avg_amount_7d = _avg_from_entries(amt_entries_7d)

    return {
        "txn_count_1h": len(txn_1h),
        "txn_count_24h": len(txn_24h),
        "sum_amount_24h": sum_amount_24h,
        "avg_amount_7d": avg_amount_7d,
        "distinct_credit_customers_24h": distinct_24h,
    }


def _sum_from_entries(entries: list) -> float:
    total = 0.0
    for entry in entries:
        parts = entry.decode("utf-8") if isinstance(entry, bytes) else entry
        try:
            total += float(parts.split(":")[-1])
        except (ValueError, IndexError):
            pass
    return total


def _avg_from_entries(entries: list) -> float:
    if not entries:
        return 0.0
    total = 0.0
    count = 0
    for entry in entries:
        parts = entry.decode("utf-8") if isinstance(entry, bytes) else entry
        try:
            total += float(parts.split(":")[-1])
            count += 1
        except (ValueError, IndexError):
            pass
    return total / count if count > 0 else 0.0
