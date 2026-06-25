import json
import threading
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient


# ── consumer ──────────────────────────────────────────────────────────────────

class TestConsumer:
    def test_stores_notification_on_message(self):
        from lms_mock.consumer import start_consumer_thread
        from confluent_kafka import KafkaError

        stop = threading.Event()
        received = []

        msg = MagicMock()
        msg.error.return_value = None
        msg.value.return_value = json.dumps({"entity_id": "c001", "offer_code": "TEST"}).encode()

        consumer = MagicMock()
        poll_results = [msg]
        def poll(timeout):
            if poll_results:
                return poll_results.pop(0)
            stop.set()
            return None
        consumer.poll.side_effect = poll

        with patch("lms_mock.consumer.make_consumer", return_value=consumer):
            t = start_consumer_thread("localhost:9092", "feature-decision", lambda p: received.append(p), stop)
            t.join(timeout=3)

        assert len(received) == 1
        assert received[0]["entity_id"] == "c001"

    def test_ignores_partition_eof_error(self):
        from lms_mock.consumer import start_consumer_thread
        from confluent_kafka import KafkaError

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

        with patch("lms_mock.consumer.make_consumer", return_value=consumer):
            t = start_consumer_thread("localhost:9092", "feature-decision", lambda p: None, stop)
            t.join(timeout=3)

    def test_logs_non_eof_kafka_error(self):
        from lms_mock.consumer import start_consumer_thread
        from confluent_kafka import KafkaError

        stop = threading.Event()
        err = MagicMock()
        err.code.return_value = KafkaError.UNKNOWN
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

        with patch("lms_mock.consumer.make_consumer", return_value=consumer):
            t = start_consumer_thread("localhost:9092", "feature-decision", lambda p: None, stop)
            t.join(timeout=3)

    def test_skips_malformed_message(self):
        from lms_mock.consumer import start_consumer_thread

        stop = threading.Event()
        received = []
        msg = MagicMock()
        msg.error.return_value = None
        msg.value.return_value = b"not json {{{{"

        consumer = MagicMock()
        poll_results = [msg]
        def poll(timeout):
            if poll_results:
                return poll_results.pop(0)
            stop.set()
            return None
        consumer.poll.side_effect = poll

        with patch("lms_mock.consumer.make_consumer", return_value=consumer):
            t = start_consumer_thread("localhost:9092", "feature-decision", lambda p: received.append(p), stop)
            t.join(timeout=3)

        assert len(received) == 0

    def test_make_consumer_subscribes(self):
        from lms_mock.consumer import make_consumer
        with patch("lms_mock.consumer.Consumer") as MockConsumer:
            mock_c = MagicMock()
            MockConsumer.return_value = mock_c
            make_consumer("localhost:9092", "feature-decision")
            mock_c.subscribe.assert_called_once_with(["feature-decision"])


# ── FastAPI app ───────────────────────────────────────────────────────────────

@pytest.fixture
def client():
    import lms_mock.app as app_module
    app_module._notifications.clear()
    app_module._stop_event.clear()

    with patch("lms_mock.app.start_consumer_thread"):
        with TestClient(app_module.app) as c:
            yield c


class TestAppEndpoints:
    def test_healthz(self, client):
        r = client.get("/healthz")
        assert r.status_code == 200
        assert r.json()["status"] == "ok"

    def test_get_notifications_empty(self, client):
        r = client.get("/notifications")
        assert r.status_code == 200
        assert r.json() == []

    def test_get_notifications_returns_stored(self, client):
        import lms_mock.app as app_module
        app_module._notifications.append({"entity_id": "c001", "offer_code": "TIET_KIEM_LINH_HOAT"})
        r = client.get("/notifications")
        assert r.status_code == 200
        assert len(r.json()) == 1
        assert r.json()[0]["offer_code"] == "TIET_KIEM_LINH_HOAT"

    def test_delete_notifications_clears(self, client):
        import lms_mock.app as app_module
        app_module._notifications.append({"entity_id": "c001", "offer_code": "X"})
        r = client.delete("/notifications")
        assert r.status_code == 200
        assert r.json()["cleared"] == 1
        r2 = client.get("/notifications")
        assert r2.json() == []

    def test_on_decision_stores_payload(self):
        import lms_mock.app as app_module
        app_module._notifications.clear()
        app_module._on_decision({"entity_id": "c002", "offer_code": "FX_REMITTANCE"})
        assert len(app_module._notifications) == 1
        assert app_module._notifications[0]["entity_id"] == "c002"

    def test_on_decision_appends_multiple(self):
        import lms_mock.app as app_module
        app_module._notifications.clear()
        app_module._on_decision({"entity_id": "c001", "offer_code": "A"})
        app_module._on_decision({"entity_id": "c002", "offer_code": "B"})
        assert len(app_module._notifications) == 2

    def test_get_notifications_returns_copy(self, client):
        import lms_mock.app as app_module
        app_module._notifications.append({"entity_id": "c001", "offer_code": "X"})
        r1 = client.get("/notifications")
        app_module._notifications.append({"entity_id": "c002", "offer_code": "Y"})
        r2 = client.get("/notifications")
        assert len(r2.json()) == 2


# ── models ────────────────────────────────────────────────────────────────────

class TestModels:
    def test_notification_model(self):
        from lms_mock.models import Notification
        n = Notification(
            entity_id="c001",
            rule_id="R001",
            offer_code="TIET_KIEM_LINH_HOAT",
            channel="PUSH",
            eval_ts="2024-01-01T00:00:00+00:00",
            jdm_version=1,
        )
        assert n.channel == "PUSH"
        assert n.offer_code == "TIET_KIEM_LINH_HOAT"
