import json
import threading
from pathlib import Path
from unittest.mock import MagicMock, patch, call

import pytest
from fastapi.testclient import TestClient

RULES_DIR = Path(__file__).parent.parent.parent / "rules"


def _load_jdm(filename: str) -> dict:
    return json.loads((RULES_DIR / filename).read_text())


R001_JDM = _load_jdm("R001_high_activity_saver.json")
R002_JDM = _load_jdm("R002_fx_remittance.json")
R003_JDM = _load_jdm("R003_sme_upsell.json")
R004_JDM = _load_jdm("R004_priority_wealth.json")

SAMPLE_RULES = {
    "R001": {"version": 1, "jdm_json": R001_JDM},
    "R002": {"version": 1, "jdm_json": R002_JDM},
}


# ── engine ────────────────────────────────────────────────────────────────────

class TestEngine:
    def test_r001_match(self):
        from decision_service.engine import load_decision, evaluate
        d = load_decision(R001_JDM)
        result = evaluate(d, {"txn_count_24h": 6, "sum_amount_24h": 600_000_000})
        assert result.matched is True
        assert result.offer_code == "TIET_KIEM_LINH_HOAT"

    def test_r001_no_match(self):
        from decision_service.engine import load_decision, evaluate
        d = load_decision(R001_JDM)
        result = evaluate(d, {"txn_count_24h": 1, "sum_amount_24h": 100})
        assert result.matched is False
        assert result.offer_code is None

    def test_r002_match(self):
        from decision_service.engine import load_decision, evaluate
        d = load_decision(R002_JDM)
        result = evaluate(d, {"is_high_value": True, "ccy": "USD"})
        assert result.matched is True
        assert result.offer_code == "FX_REMITTANCE"

    def test_r003_match(self):
        from decision_service.engine import load_decision, evaluate
        d = load_decision(R003_JDM)
        result = evaluate(d, {"distinct_credit_customers_24h": 15})
        assert result.matched is True
        assert result.offer_code == "SME_PAYROLL"

    def test_r004_match(self):
        from decision_service.engine import load_decision, evaluate
        d = load_decision(R004_JDM)
        result = evaluate(d, {"customer_segment": "PRIORITY", "avg_amount_7d": 300_000_000})
        assert result.matched is True
        assert result.offer_code == "PRIORITY_WEALTH"

    def test_evaluate_raises_on_engine_error(self):
        from decision_service.engine import evaluate
        bad_decision = MagicMock()
        bad_decision.evaluate.side_effect = RuntimeError("engine crash")
        with pytest.raises(RuntimeError):
            evaluate(bad_decision, {})

    def test_get_or_compile_returns_cached_on_same_version(self):
        from decision_service.engine import get_or_compile, _decision_cache, _cache_lock
        with _cache_lock:
            _decision_cache.clear()
        d1 = get_or_compile("R_TEST_CACHE", 1, R001_JDM)
        d2 = get_or_compile("R_TEST_CACHE", 1, R001_JDM)
        assert d1 is d2

    def test_get_or_compile_recompiles_on_version_change(self):
        from decision_service.engine import get_or_compile, _decision_cache, _cache_lock
        with _cache_lock:
            _decision_cache.clear()
        d1 = get_or_compile("R_TEST_VER", 1, R001_JDM)
        d2 = get_or_compile("R_TEST_VER", 2, R001_JDM)
        assert d1 is not d2

    def test_get_or_compile_decision_evaluates_correctly(self):
        from decision_service.engine import get_or_compile, evaluate, _decision_cache, _cache_lock
        with _cache_lock:
            _decision_cache.clear()
        d = get_or_compile("R_EVAL_TEST", 1, R001_JDM)
        result = evaluate(d, {"txn_count_24h": 10, "sum_amount_24h": 800_000_000})
        assert result.matched is True


# ── metrics ───────────────────────────────────────────────────────────────────

class TestMetrics:
    def setup_method(self):
        from decision_service.metrics import reset
        reset()

    def test_increment_default(self):
        from decision_service.metrics import increment, get_metrics
        increment("messages_processed")
        assert get_metrics()["messages_processed"] == 1

    def test_increment_custom_amount(self):
        from decision_service.metrics import increment, get_metrics
        increment("rules_fired", 5)
        assert get_metrics()["rules_fired"] == 5

    def test_get_metrics_returns_copy(self):
        from decision_service.metrics import get_metrics
        m1 = get_metrics()
        m1["messages_processed"] = 9999
        m2 = get_metrics()
        assert m2["messages_processed"] != 9999

    def test_reset_zeroes_counters(self):
        from decision_service.metrics import increment, reset, get_metrics
        increment("messages_processed", 10)
        reset()
        assert get_metrics()["messages_processed"] == 0

    def test_thread_safe_increment(self):
        from decision_service.metrics import increment, get_metrics, reset
        reset()
        threads = [threading.Thread(target=lambda: increment("messages_processed")) for _ in range(100)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert get_metrics()["messages_processed"] == 100


# ── db ────────────────────────────────────────────────────────────────────────

class TestDB:
    def test_load_active_rules(self):
        from decision_service.db import load_active_rules
        cur = MagicMock()
        cur.__enter__ = lambda s: s
        cur.__exit__ = MagicMock(return_value=False)
        cur.fetchall.return_value = [("R001", 1, {"nodes": []})]
        conn = MagicMock()
        conn.cursor.return_value = cur
        rules = load_active_rules(conn)
        assert "R001" in rules
        assert rules["R001"]["version"] == 1

    def test_insert_rule_version(self):
        from decision_service.db import insert_rule_version
        cur = MagicMock()
        cur.__enter__ = lambda s: s
        cur.__exit__ = MagicMock(return_value=False)
        cur.fetchone.return_value = (2,)
        conn = MagicMock()
        conn.cursor.return_value = cur
        version = insert_rule_version(conn, "R001", {"nodes": []})
        assert version == 2
        conn.commit.assert_called_once()

    def test_get_connection_called_with_config(self):
        from decision_service.db import get_connection
        from decision_service.config import DecisionServiceConfig
        config = DecisionServiceConfig()
        with patch("decision_service.db.psycopg2.connect") as mock_connect:
            mock_connect.return_value = MagicMock()
            get_connection(config)
            mock_connect.assert_called_once()

    def test_start_rule_reload_thread_returns_thread(self):
        from decision_service.db import start_rule_reload_thread
        from decision_service.config import DecisionServiceConfig
        config = DecisionServiceConfig()
        config.rule_reload_interval_sec = 0
        stop = threading.Event()
        called = threading.Event()

        def on_reload(rules):
            called.set()
            stop.set()

        with patch("decision_service.db.get_connection") as mock_conn:
            mock_conn.return_value = MagicMock()
            with patch("decision_service.db.load_active_rules") as mock_load:
                mock_load.return_value = {}
                t = start_rule_reload_thread(config, on_reload, stop)
                called.wait(timeout=3)
                assert called.is_set()


# ── kafka_producer ────────────────────────────────────────────────────────────

class TestKafkaProducer:
    def test_produce_decision(self):
        from decision_service.kafka_producer import produce_decision
        producer = MagicMock()
        produce_decision(producer, "feature-decision", "c001", "R001", "TIET_KIEM_LINH_HOAT", 1)
        producer.produce.assert_called_once()
        kwargs = producer.produce.call_args[1]
        assert kwargs["key"] == b"c001"
        payload = json.loads(kwargs["value"])
        assert payload["offer_code"] == "TIET_KIEM_LINH_HOAT"
        assert payload["channel"] == "PUSH"

    def test_produce_audit_matched(self):
        from decision_service.kafka_producer import produce_audit
        producer = MagicMock()
        produce_audit(producer, "feature-audit", "c001", True, "R001", "TIET_KIEM_LINH_HOAT", 1)
        payload = json.loads(producer.produce.call_args[1]["value"])
        assert payload["matched"] is True

    def test_produce_audit_no_match(self):
        from decision_service.kafka_producer import produce_audit
        producer = MagicMock()
        produce_audit(producer, "feature-audit", "c001", False, None, None, 1)
        payload = json.loads(producer.produce.call_args[1]["value"])
        assert payload["matched"] is False
        assert payload["offer_code"] is None

    def test_delivery_report_no_error(self):
        from decision_service.kafka_producer import _delivery_report
        _delivery_report(None, MagicMock())

    def test_delivery_report_logs_error(self):
        from decision_service.kafka_producer import _delivery_report
        msg = MagicMock()
        msg.topic.return_value = "test-topic"
        _delivery_report("some error", msg)

    def test_make_producer(self):
        from decision_service.kafka_producer import make_producer
        with patch("decision_service.kafka_producer.Producer") as MockProducer:
            MockProducer.return_value = MagicMock()
            p = make_producer("localhost:9092")
            assert p is not None


# ── kafka_consumer ────────────────────────────────────────────────────────────

class TestKafkaConsumer:
    def test_start_consumer_thread_calls_on_message(self):
        from decision_service.kafka_consumer import start_consumer_thread
        from decision_service.config import DecisionServiceConfig

        config = DecisionServiceConfig()
        stop = threading.Event()
        received = []

        msg = MagicMock()
        msg.error.return_value = None
        msg.value.return_value = json.dumps({"debit_customer": "c001"}).encode()

        poll_calls = [msg, None]
        consumer = MagicMock()
        consumer.poll.side_effect = lambda timeout: (
            poll_calls.pop(0) if poll_calls else (stop.set() or None)
        )

        def on_msg(payload):
            received.append(payload)
            stop.set()

        with patch("decision_service.kafka_consumer.make_consumer", return_value=consumer):
            t = start_consumer_thread(config, on_msg, stop)
            t.join(timeout=3)

        assert len(received) >= 1
        assert received[0]["debit_customer"] == "c001"

    def test_consumer_handles_kafka_error(self):
        from decision_service.kafka_consumer import start_consumer_thread
        from decision_service.config import DecisionServiceConfig
        from confluent_kafka import KafkaError

        config = DecisionServiceConfig()
        stop = threading.Event()

        err = MagicMock()
        err.code.return_value = KafkaError._PARTITION_EOF
        msg = MagicMock()
        msg.error.return_value = err

        consumer = MagicMock()
        poll_results = [msg]
        def poll(timeout):
            if poll_results:
                return poll_results.pop(0)
            stop.set()
            return None
        consumer.poll.side_effect = poll

        with patch("decision_service.kafka_consumer.make_consumer", return_value=consumer):
            t = start_consumer_thread(config, lambda p: None, stop)
            t.join(timeout=3)


# ── FastAPI endpoints ─────────────────────────────────────────────────────────

@pytest.fixture
def client():
    import decision_service.app as app_module
    app_module._rules.clear()
    app_module._rules.update(SAMPLE_RULES)
    app_module._stop_event.clear()

    from fastapi.testclient import TestClient
    from decision_service.app import app

    mock_conn = MagicMock()
    cur = MagicMock()
    cur.__enter__ = lambda s: s
    cur.__exit__ = MagicMock(return_value=False)
    cur.fetchall.return_value = [("R001", 1, R001_JDM), ("R002", 1, R002_JDM)]
    mock_conn.cursor.return_value = cur

    with patch("decision_service.app.get_connection", return_value=mock_conn), \
         patch("decision_service.app.start_rule_reload_thread"), \
         patch("decision_service.app.start_consumer_thread"), \
         patch("decision_service.app.make_producer", return_value=MagicMock()):
        with TestClient(app, raise_server_exceptions=True) as c:
            yield c


class TestEndpoints:
    def test_healthz(self, client):
        r = client.get("/healthz")
        assert r.status_code == 200
        assert r.json()["status"] == "ok"

    def test_metrics_returns_counters(self, client):
        from decision_service.metrics import reset
        reset()
        r = client.get("/metrics")
        assert r.status_code == 200
        assert "messages_processed" in r.json()

    def test_get_rules_returns_active(self, client):
        r = client.get("/rules")
        assert r.status_code == 200
        assert "R001" in r.json()

    def test_evaluate_r001_match(self, client):
        r = client.post("/evaluate", json={
            "debit_customer": "c001",
            "amount": 10000.0,
            "ccy": "VND",
            "is_high_value": False,
            "hour_of_day": 10,
            "txn_count_1h": 2,
            "txn_count_24h": 6,
            "sum_amount_24h": 700_000_000,
            "avg_amount_7d": 50_000_000,
            "distinct_credit_customers_24h": 3,
            "customer_segment": "MASS",
        })
        assert r.status_code == 200
        results = r.json()["results"]
        r001 = next((x for x in results if x["rule_set"] == "R001"), None)
        assert r001 is not None
        assert r001["matched"] is True
        assert r001["offer_code"] == "TIET_KIEM_LINH_HOAT"

    def test_evaluate_r002_match(self, client):
        r = client.post("/evaluate", json={
            "debit_customer": "c001",
            "amount": 5000.0,
            "ccy": "USD",
            "is_high_value": True,
            "hour_of_day": 9,
            "txn_count_1h": 1,
            "txn_count_24h": 2,
            "sum_amount_24h": 100_000_000,
            "avg_amount_7d": 50_000_000,
            "distinct_credit_customers_24h": 1,
            "customer_segment": "MASS",
        })
        assert r.status_code == 200
        results = r.json()["results"]
        r002 = next((x for x in results if x["rule_set"] == "R002"), None)
        assert r002 is not None
        assert r002["matched"] is True

    def test_evaluate_no_match(self, client):
        r = client.post("/evaluate", json={
            "debit_customer": "c001",
            "amount": 100.0,
            "ccy": "VND",
            "is_high_value": False,
            "hour_of_day": 8,
            "txn_count_1h": 0,
            "txn_count_24h": 1,
            "sum_amount_24h": 100.0,
            "avg_amount_7d": 50.0,
            "distinct_credit_customers_24h": 1,
            "customer_segment": "MASS",
        })
        assert r.status_code == 200
        results = r.json()["results"]
        assert all(not x["matched"] for x in results)

    def test_post_rules(self, client):
        with patch("decision_service.app.get_connection") as mock_conn_fn, \
             patch("decision_service.app.insert_rule_version") as mock_insert, \
             patch("decision_service.app.load_active_rules") as mock_load:
            mock_conn = MagicMock()
            mock_conn_fn.return_value = mock_conn
            mock_insert.return_value = 2
            mock_load.return_value = SAMPLE_RULES
            r = client.post("/rules", json={
                "rule_set": "R001",
                "jdm_json": R001_JDM,
            })
            assert r.status_code == 201
            assert r.json()["version"] == 2


# ── _process_feature_message ──────────────────────────────────────────────────

class TestProcessFeatureMessage:
    def setup_method(self):
        import decision_service.app as app_module
        from decision_service.metrics import reset
        app_module._rules.clear()
        app_module._rules.update(SAMPLE_RULES)
        app_module._producer = MagicMock()
        reset()

    def test_process_fires_decision_on_r001_match(self):
        import decision_service.app as app_module
        with patch("decision_service.app.produce_decision") as mock_pd, \
             patch("decision_service.app.produce_audit"):
            app_module._process_feature_message({
                "debit_customer": "c001",
                "txn_count_24h": 6,
                "sum_amount_24h": 700_000_000,
                "is_high_value": False,
                "ccy": "VND",
            })
            mock_pd.assert_called()

    def test_process_always_produces_audit(self):
        import decision_service.app as app_module
        with patch("decision_service.app.produce_decision"), \
             patch("decision_service.app.produce_audit") as mock_pa:
            app_module._process_feature_message({
                "debit_customer": "c001",
                "txn_count_24h": 1,
                "sum_amount_24h": 100,
            })
            assert mock_pa.call_count == len(SAMPLE_RULES)

    def test_process_increments_messages_processed(self):
        import decision_service.app as app_module
        from decision_service.metrics import get_metrics, reset
        reset()
        with patch("decision_service.app.produce_decision"), \
             patch("decision_service.app.produce_audit"):
            app_module._process_feature_message({"debit_customer": "c001"})
            assert get_metrics()["messages_processed"] == 1

    def test_process_increments_rules_fired_on_match(self):
        import decision_service.app as app_module
        from decision_service.metrics import get_metrics, reset
        reset()
        with patch("decision_service.app.produce_decision"), \
             patch("decision_service.app.produce_audit"):
            app_module._process_feature_message({
                "debit_customer": "c001",
                "txn_count_24h": 10,
                "sum_amount_24h": 999_000_000,
            })
            assert get_metrics()["rules_fired"] >= 1

    def test_process_reuses_module_producer(self):
        """_process_feature_message must use module-level _producer, not create a new one."""
        import decision_service.app as app_module
        mock_producer = MagicMock()
        app_module._producer = mock_producer
        with patch("decision_service.app.produce_decision"), \
             patch("decision_service.app.produce_audit"):
            app_module._process_feature_message({"debit_customer": "c001"})
        mock_producer.poll.assert_called()

    def test_on_rules_reload_updates_rules(self):
        import decision_service.app as app_module
        app_module._on_rules_reload({"R003": {"version": 2, "jdm_json": R003_JDM}})
        assert "R003" in app_module._rules
        assert "R001" not in app_module._rules

    def test_producer_not_created_per_message(self):
        """make_producer must NOT be called inside _process_feature_message."""
        import decision_service.app as app_module
        with patch("decision_service.app.make_producer") as mock_make, \
             patch("decision_service.app.produce_decision"), \
             patch("decision_service.app.produce_audit"):
            app_module._process_feature_message({"debit_customer": "c001"})
            mock_make.assert_not_called()


# ── consumer extra coverage ───────────────────────────────────────────────────

class TestKafkaConsumerExtra:
    def test_consumer_logs_non_eof_error(self):
        from decision_service.kafka_consumer import start_consumer_thread
        from decision_service.config import DecisionServiceConfig
        from confluent_kafka import KafkaError

        config = DecisionServiceConfig()
        stop = threading.Event()

        err = MagicMock()
        err.code.return_value = KafkaError.UNKNOWN  # not EOF
        msg = MagicMock()
        msg.error.return_value = err

        consumer = MagicMock()
        poll_results = [msg]
        def poll(timeout):
            if poll_results:
                return poll_results.pop(0)
            stop.set()
            return None
        consumer.poll.side_effect = poll

        with patch("decision_service.kafka_consumer.make_consumer", return_value=consumer):
            t = start_consumer_thread(config, lambda p: None, stop)
            t.join(timeout=3)

    def test_consumer_handles_json_decode_error(self):
        from decision_service.kafka_consumer import start_consumer_thread
        from decision_service.config import DecisionServiceConfig

        config = DecisionServiceConfig()
        stop = threading.Event()
        received = []

        bad_msg = MagicMock()
        bad_msg.error.return_value = None
        bad_msg.value.return_value = b"not valid json {{{{"

        consumer = MagicMock()
        poll_results = [bad_msg]
        def poll(timeout):
            if poll_results:
                return poll_results.pop(0)
            stop.set()
            return None
        consumer.poll.side_effect = poll

        with patch("decision_service.kafka_consumer.make_consumer", return_value=consumer):
            t = start_consumer_thread(config, lambda p: received.append(p), stop)
            t.join(timeout=3)

        assert len(received) == 0  # bad message was skipped


# ── models ────────────────────────────────────────────────────────────────────

class TestModels:
    def test_feature_vector_valid(self):
        from decision_service.models import FeatureVector
        fv = FeatureVector(
            debit_customer="c001", amount=1000.0, ccy="VND",
            is_high_value=False, hour_of_day=10,
            txn_count_1h=1, txn_count_24h=3, sum_amount_24h=3000.0,
            avg_amount_7d=1000.0, distinct_credit_customers_24h=2,
            customer_segment="MASS",
        )
        assert fv.debit_customer == "c001"

    def test_decision_payload_default_channel(self):
        from decision_service.models import DecisionPayload
        dp = DecisionPayload(
            entity_id="c001", rule_id="R001", offer_code="TEST",
            eval_ts="2024-01-01T00:00:00+00:00", jdm_version=1,
        )
        assert dp.channel == "PUSH"

    def test_audit_record_no_match(self):
        from decision_service.models import AuditRecord
        ar = AuditRecord(
            entity_id="c001", matched=False, rule_id=None, offer_code=None,
            eval_ts="2024-01-01T00:00:00+00:00", jdm_version=1,
        )
        assert ar.matched is False
        assert ar.rule_id is None
