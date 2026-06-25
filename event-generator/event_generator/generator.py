import json
import logging
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

from confluent_kafka import Producer

from event_generator.config import GeneratorConfig

logger = logging.getLogger(__name__)

# Amount ranges per currency (min, max) in base units
_AMOUNT_RANGES: dict[str, tuple[int, int]] = {
    "VND": (50_000, 500_000_000),
    "USD": (10, 20_000),
    "EUR": (10, 18_000),
}


@dataclass
class FTEvent:
    ft_id: str
    credit_customer: str
    credit_account: str
    debit_customer: str
    debit_account: str
    amount: Decimal
    ccy: str
    f3_time: str

    def to_dict(self) -> dict:
        return {
            "ft_id": self.ft_id,
            "credit_customer": self.credit_customer,
            "credit_account": self.credit_account,
            "debit_customer": self.debit_customer,
            "debit_account": self.debit_account,
            "amount": str(self.amount),
            "ccy": self.ccy,
            "f3_time": self.f3_time,
        }


def _build_customer_pool(num_customers: int) -> list[str]:
    return [f"debit_customer_{i:03d}" for i in range(1, num_customers + 1)]


def _build_account_id(customer_id: str) -> str:
    return f"ACC{customer_id[-3:]}0001"


def generate_event(
    rng: random.Random,
    customer_pool: list[str],
    currencies: list[str],
    currency_weights: list[float],
) -> FTEvent:
    debit_idx = rng.randrange(len(customer_pool))
    debit_customer = customer_pool[debit_idx]
    credit_idx = rng.randrange(len(customer_pool) - 1)
    if credit_idx >= debit_idx:
        credit_idx += 1
    credit_customer = customer_pool[credit_idx]
    ccy = rng.choices(currencies, weights=currency_weights, k=1)[0]
    lo, hi = _AMOUNT_RANGES[ccy]
    raw_amount = Decimal(str(round(rng.uniform(lo, hi), 2)))

    return FTEvent(
        ft_id=str(uuid.uuid4()),
        credit_customer=credit_customer,
        credit_account=_build_account_id(credit_customer),
        debit_customer=debit_customer,
        debit_account=_build_account_id(debit_customer),
        amount=raw_amount,
        ccy=ccy,
        f3_time=datetime.now(timezone.utc).isoformat(),
    )


def _delivery_report(err: object, msg: object) -> None:
    if err:
        logger.error("Delivery failed: %s", err)


def run_generator(config: GeneratorConfig, max_events: int | None = None) -> None:
    producer = Producer({"bootstrap.servers": config.bootstrap_servers})
    customer_pool = _build_customer_pool(config.num_customers)
    rng = random.Random()
    interval = 1.0 / config.tps
    count = 0

    logger.info("Starting event generator at %d TPS → topic=%s", config.tps, config.topic)

    try:
        while max_events is None or count < max_events:
            start = time.monotonic()
            event = generate_event(rng, customer_pool, config.currencies, config.currency_weights)
            payload = json.dumps(event.to_dict()).encode("utf-8")
            producer.produce(
                config.topic,
                key=event.debit_customer.encode("utf-8"),
                value=payload,
                callback=_delivery_report,
            )
            producer.poll(0)
            count += 1
            elapsed = time.monotonic() - start
            sleep_time = interval - elapsed
            if sleep_time > 0:
                time.sleep(sleep_time)
    except KeyboardInterrupt:
        logger.info("Generator stopped by user after %d events", count)
    finally:
        producer.flush()
        logger.info("Flushed producer. Total events sent: %d", count)
