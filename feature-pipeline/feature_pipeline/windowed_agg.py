import logging
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Protocol

logger = logging.getLogger(__name__)

# Window durations in seconds
_WINDOW_1H = 3600
_WINDOW_24H = 86_400
_WINDOW_7D = 604_800

_CMDS_PER_CUSTOMER = 5  # zcount(1h), zcount(24h), zrangebyscore(24h amt), zrangebyscore(7d amt), pfcount(24h)


class RedisClientProtocol(Protocol):
    def zadd(self, name: str, mapping: dict) -> None: ...
    def zrangebyscore(self, name: str, min: float, max: float) -> list: ...
    def zcount(self, name: str, min: float, max: float) -> int: ...
    def zremrangebyscore(self, name: str, min: float, max: float) -> None: ...
    def pfadd(self, name: str, *values: str) -> int: ...
    def pfcount(self, *names: str) -> int: ...
    def expire(self, name: str, seconds: int) -> None: ...
    def pipeline(self, transaction: bool = True): ...


def _now_ms() -> float:
    return time.time() * 1000


def _epoch_ms(ts_value) -> float:
    """Convert various timestamp types to epoch milliseconds."""
    if hasattr(ts_value, "timestamp"):
        return ts_value.timestamp() * 1000
    return float(ts_value)


def _to_utc_datetime(ts_value, ts_ms: float) -> datetime:
    if hasattr(ts_value, "strftime"):
        if ts_value.tzinfo is None:
            return ts_value.replace(tzinfo=timezone.utc)
        return ts_value
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)


def update_windows(rows: list[dict], redis_client: RedisClientProtocol) -> None:
    """Batch-write Redis state for all rows in the micro-batch via a single pipeline."""
    seen_customers: set[str] = set()
    pipe = redis_client.pipeline(transaction=False)

    for row in rows:
        customer = row["debit_customer"]
        ts_ms = _epoch_ms(row["f3_time"])
        amount = float(row["amount"])
        credit = row["credit_customer"]

        txn_key = f"txn:{customer}:ts"
        amt_key = f"amt:{customer}:ts"

        # Hourly HLL key enables true 24-hour sliding window via PFCOUNT union
        dt = _to_utc_datetime(row["f3_time"], ts_ms)
        hll_hour_key = f"hll:{customer}:{dt.strftime('%Y%m%d%H')}"

        pipe.zadd(txn_key, {f"{ts_ms}:{row['ft_id']}": ts_ms})
        pipe.zadd(amt_key, {f"{ts_ms}:{row['ft_id']}:{amount}": ts_ms})
        pipe.pfadd(hll_hour_key, credit)
        pipe.expire(hll_hour_key, _WINDOW_24H + 7200)  # 26h TTL per hourly bucket

        # Prune + set TTL only once per customer per batch to avoid duplicate commands
        if customer not in seen_customers:
            cutoff_7d = ts_ms - _WINDOW_7D * 1000
            pipe.expire(txn_key, _WINDOW_7D + 3600)
            pipe.expire(amt_key, _WINDOW_7D + 3600)
            pipe.zremrangebyscore(txn_key, "-inf", cutoff_7d)
            pipe.zremrangebyscore(amt_key, "-inf", cutoff_7d)
            seen_customers.add(customer)

    pipe.execute()


def fetch_windows_batch(customers: list[str], redis_client: RedisClientProtocol) -> dict[str, dict]:
    """Fetch windowed aggregates for all customers in one Redis pipeline round-trip."""
    if not customers:
        return {}

    now_ms = _now_ms()
    cutoff_1h = now_ms - _WINDOW_1H * 1000
    cutoff_24h = now_ms - _WINDOW_24H * 1000
    cutoff_7d = now_ms - _WINDOW_7D * 1000
    now_dt = datetime.now(timezone.utc)

    pipe = redis_client.pipeline(transaction=False)

    for customer in customers:
        txn_key = f"txn:{customer}:ts"
        amt_key = f"amt:{customer}:ts"
        # PFCOUNT accepts multiple keys — returns cardinality of the union without a temp key
        hll_keys = [
            f"hll:{customer}:{(now_dt - timedelta(hours=i)).strftime('%Y%m%d%H')}"
            for i in range(24)
        ]
        pipe.zcount(txn_key, cutoff_1h, "+inf")
        pipe.zcount(txn_key, cutoff_24h, "+inf")
        pipe.zrangebyscore(amt_key, cutoff_24h, "+inf")
        pipe.zrangebyscore(amt_key, cutoff_7d, "+inf")
        pipe.pfcount(*hll_keys)

    results = pipe.execute()

    agg_by_customer: dict[str, dict] = {}
    for i, customer in enumerate(customers):
        base = i * _CMDS_PER_CUSTOMER
        agg_by_customer[customer] = {
            "txn_count_1h": int(results[base]),
            "txn_count_24h": int(results[base + 1]),
            "sum_amount_24h": _sum_from_entries(results[base + 2]),
            "avg_amount_7d": _avg_from_entries(results[base + 3]),
            "distinct_credit_customers_24h": int(results[base + 4]),
        }

    return agg_by_customer


def fetch_windows(customer: str, redis_client: RedisClientProtocol) -> dict:
    """Return current windowed aggregate values for a single customer."""
    return fetch_windows_batch([customer], redis_client)[customer]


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
