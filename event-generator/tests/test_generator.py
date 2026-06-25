import json
import random
import time
from decimal import Decimal
from unittest.mock import MagicMock, patch, call

import pytest

from event_generator.config import GeneratorConfig
from event_generator.generator import (
    FTEvent,
    _build_account_id,
    _build_customer_pool,
    generate_event,
    run_generator,
    _delivery_report,
)


# ── helpers ───────────────────────────────────────────────────────────────────

CURRENCIES = ["VND", "USD", "EUR"]
WEIGHTS = [0.7, 0.2, 0.1]


def _pool(n: int = 200) -> list[str]:
    return _build_customer_pool(n)


# ── FTEvent ───────────────────────────────────────────────────────────────────

class TestFTEvent:
    def test_to_dict_keys(self):
        event = FTEvent(
            ft_id="id-1",
            credit_customer="c001",
            credit_account="ACC0011",
            debit_customer="c002",
            debit_account="ACC0021",
            amount=Decimal("12345.67"),
            ccy="VND",
            f3_time="2024-01-01T00:00:00+00:00",
        )
        d = event.to_dict()
        expected_keys = {"ft_id", "credit_customer", "credit_account", "debit_customer", "debit_account", "amount", "ccy", "f3_time"}
        assert set(d.keys()) == expected_keys

    def test_amount_serialized_as_string(self):
        event = FTEvent("id", "c", "CA", "d", "DA", Decimal("99.99"), "USD", "2024-01-01T00:00:00+00:00")
        assert isinstance(event.to_dict()["amount"], str)
        assert "." in event.to_dict()["amount"]

    def test_amount_is_decimal_not_float(self):
        event = FTEvent("id", "c", "CA", "d", "DA", Decimal("100.00"), "VND", "2024-01-01T00:00:00+00:00")
        assert isinstance(event.amount, Decimal)

    def test_to_dict_json_serializable(self):
        event = FTEvent("id", "c", "CA", "d", "DA", Decimal("1000.50"), "EUR", "2024-01-01T00:00:00+00:00")
        json_str = json.dumps(event.to_dict())
        parsed = json.loads(json_str)
        assert parsed["amount"] == "1000.50"


# ── customer pool ─────────────────────────────────────────────────────────────

class TestCustomerPool:
    def test_pool_size(self):
        pool = _pool(200)
        assert len(pool) == 200

    def test_pool_unique(self):
        pool = _pool(200)
        assert len(set(pool)) == 200

    def test_pool_format(self):
        pool = _pool(5)
        assert pool[0] == "debit_customer_001"
        assert pool[4] == "debit_customer_005"

    def test_build_account_id(self):
        acc = _build_account_id("debit_customer_042")
        assert acc.startswith("ACC")
        assert "042" in acc


# ── generate_event ────────────────────────────────────────────────────────────

class TestGenerateEvent:
    def _rng(self) -> random.Random:
        return random.Random(42)

    def test_event_debit_differs_from_credit(self):
        rng = self._rng()
        pool = _pool()
        for _ in range(20):
            event = generate_event(rng, pool, CURRENCIES, WEIGHTS)
            assert event.debit_customer != event.credit_customer

    def test_event_ccy_in_allowed(self):
        rng = self._rng()
        pool = _pool()
        for _ in range(50):
            event = generate_event(rng, pool, CURRENCIES, WEIGHTS)
            assert event.ccy in CURRENCIES

    def test_event_amount_is_decimal(self):
        rng = self._rng()
        pool = _pool()
        event = generate_event(rng, pool, CURRENCIES, WEIGHTS)
        assert isinstance(event.amount, Decimal)

    def test_event_amount_positive(self):
        rng = self._rng()
        pool = _pool()
        for _ in range(20):
            event = generate_event(rng, pool, CURRENCIES, WEIGHTS)
            assert event.amount > 0

    def test_event_ft_id_unique(self):
        rng = self._rng()
        pool = _pool()
        ids = {generate_event(rng, pool, CURRENCIES, WEIGHTS).ft_id for _ in range(100)}
        assert len(ids) == 100

    def test_event_f3_time_is_iso8601(self):
        from datetime import datetime
        rng = self._rng()
        pool = _pool()
        event = generate_event(rng, pool, CURRENCIES, WEIGHTS)
        dt = datetime.fromisoformat(event.f3_time)
        assert dt.tzinfo is not None

    def test_amount_never_float(self):
        rng = self._rng()
        pool = _pool()
        for _ in range(50):
            event = generate_event(rng, pool, CURRENCIES, WEIGHTS)
            assert not isinstance(event.amount, float)


# ── run_generator ─────────────────────────────────────────────────────────────

class TestRunGenerator:
    def test_produces_correct_number_of_events(self):
        with patch("event_generator.generator.Producer") as MockProducer:
            producer = MagicMock()
            MockProducer.return_value = producer
            config = GeneratorConfig(tps=1000)
            run_generator(config, max_events=5)
            assert producer.produce.call_count == 5

    def test_producer_flushed_after_run(self):
        with patch("event_generator.generator.Producer") as MockProducer:
            producer = MagicMock()
            MockProducer.return_value = producer
            config = GeneratorConfig(tps=1000)
            run_generator(config, max_events=1)
            producer.flush.assert_called_once()

    def test_produce_uses_debit_customer_as_key(self):
        with patch("event_generator.generator.Producer") as MockProducer:
            producer = MagicMock()
            MockProducer.return_value = producer
            config = GeneratorConfig(tps=1000)
            run_generator(config, max_events=1)
            call_kwargs = producer.produce.call_args[1]
            assert b"debit_customer_" in call_kwargs["key"]

    def test_produce_value_is_valid_json(self):
        with patch("event_generator.generator.Producer") as MockProducer:
            producer = MagicMock()
            MockProducer.return_value = producer
            config = GeneratorConfig(tps=1000)
            run_generator(config, max_events=1)
            value_bytes = producer.produce.call_args[1]["value"]
            parsed = json.loads(value_bytes)
            assert "ft_id" in parsed
            assert "amount" in parsed

    def test_stops_on_keyboard_interrupt(self):
        with patch("event_generator.generator.Producer") as MockProducer:
            producer = MagicMock()
            producer.produce.side_effect = [None, None, KeyboardInterrupt]
            MockProducer.return_value = producer
            config = GeneratorConfig(tps=1000)
            run_generator(config, max_events=None)
            producer.flush.assert_called_once()


# ── _delivery_report ──────────────────────────────────────────────────────────

class TestDeliveryReport:
    def test_no_error_does_not_raise(self):
        _delivery_report(None, MagicMock())

    def test_error_logs_without_raising(self):
        _delivery_report("some error", MagicMock())


# ── GeneratorConfig ───────────────────────────────────────────────────────────

class TestGeneratorConfig:
    def test_default_tps(self):
        config = GeneratorConfig()
        assert config.tps == 50

    def test_default_num_customers(self):
        config = GeneratorConfig()
        assert config.num_customers == 200

    def test_currencies_not_empty(self):
        config = GeneratorConfig()
        assert len(config.currencies) > 0

    def test_weights_match_currencies(self):
        config = GeneratorConfig()
        assert len(config.currencies) == len(config.currency_weights)
