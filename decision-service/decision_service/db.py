import json
import logging
import threading
import time
from typing import Callable

import psycopg2

from decision_service.config import DecisionServiceConfig

logger = logging.getLogger(__name__)


def get_connection(config: DecisionServiceConfig) -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=config.postgres_host,
        port=config.postgres_port,
        dbname=config.postgres_db,
        user=config.postgres_user,
        password=config.postgres_password,
    )


def load_active_rules(conn: psycopg2.extensions.connection) -> dict[str, dict]:
    with conn.cursor() as cur:
        cur.execute("SELECT rule_set, version, jdm_json FROM jdm_rules WHERE active = TRUE")
        rows = cur.fetchall()
    return {row[0]: {"version": row[1], "jdm_json": row[2]} for row in rows}


def insert_rule_version(
    conn: psycopg2.extensions.connection,
    rule_set: str,
    jdm_json: dict,
) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE jdm_rules SET active = FALSE WHERE rule_set = %s AND active = TRUE",
            (rule_set,),
        )
        cur.execute(
            """
            INSERT INTO jdm_rules (rule_set, version, jdm_json, active)
            VALUES (
                %s,
                COALESCE((SELECT MAX(version) FROM jdm_rules WHERE rule_set = %s), 0) + 1,
                %s,
                TRUE
            )
            RETURNING version
            """,
            (rule_set, rule_set, json.dumps(jdm_json)),
        )
        new_version = cur.fetchone()[0]
    conn.commit()
    logger.info("Inserted rule_set=%s version=%d", rule_set, new_version)
    return new_version


def start_rule_reload_thread(
    config: DecisionServiceConfig,
    on_reload: Callable[[dict[str, dict]], None],
    stop_event: threading.Event,
) -> threading.Thread:
    def _loop():
        while not stop_event.is_set():
            try:
                conn = get_connection(config)
                rules = load_active_rules(conn)
                conn.close()
                on_reload(rules)
            except Exception as exc:
                logger.error("Rule reload error: %s", exc)
            stop_event.wait(config.rule_reload_interval_sec)

    thread = threading.Thread(target=_loop, daemon=True, name="rule-reload")
    thread.start()
    return thread
