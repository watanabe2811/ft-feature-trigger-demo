import logging
import os
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI
from dotenv import load_dotenv

from lms_mock.consumer import start_consumer_thread
from lms_mock.models import Notification

load_dotenv()
logger = logging.getLogger(__name__)

_notifications: list[dict] = []
_notifications_lock = threading.Lock()
_stop_event = threading.Event()


def _on_decision(payload: dict) -> None:
    # --- LMS responsibilities (stubbed — NOT implemented here) ---
    # 1. Deduplication: LMS must deduplicate offers per customer within a configurable window
    #    to avoid sending the same offer twice. Owned by LMS per agreed design.
    # 2. Frequency capping: LMS enforces per-channel, per-customer send limits (e.g., max 3
    #    push notifications per day). Owned by LMS per agreed design.
    # 3. Consent check (Nghị định 13/2023): LMS must verify customer consent before sending
    #    any marketing communication. Owned by LMS per agreed design.
    with _notifications_lock:
        _notifications.append(payload)
    logger.info("LMS received decision for entity %s → %s", payload.get("entity_id"), payload.get("offer_code"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC_DECISION", "feature-decision")
    start_consumer_thread(bootstrap, topic, _on_decision, _stop_event)
    logger.info("LMS mock started, consuming from %s", topic)
    yield
    _stop_event.set()
    logger.info("LMS mock shutting down")


app = FastAPI(title="Mock LMS", lifespan=lifespan)


@app.get("/notifications")
def get_notifications() -> list[dict]:
    with _notifications_lock:
        return list(_notifications)


@app.delete("/notifications")
def clear_notifications() -> dict:
    with _notifications_lock:
        count = len(_notifications)
        _notifications.clear()
    return {"cleared": count}


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}
