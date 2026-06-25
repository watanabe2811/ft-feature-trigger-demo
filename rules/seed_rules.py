import json
import logging
import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

RULES_DIR = Path(__file__).parent

RULE_FILES: dict[str, str] = {
    "R001": "R001_high_activity_saver.json",
    "R002": "R002_fx_remittance.json",
    "R003": "R003_sme_upsell.json",
    "R004": "R004_priority_wealth.json",
}


def get_connection() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "ftdemo"),
        user=os.getenv("POSTGRES_USER", "ftdemo"),
        password=os.getenv("POSTGRES_PASSWORD", "ftdemo"),
    )


def seed_rules(conn: psycopg2.extensions.connection, rules_dir: Path) -> None:
    with conn.cursor() as cur:
        for rule_set, filename in RULE_FILES.items():
            jdm_path = rules_dir / filename
            jdm_json = json.loads(jdm_path.read_text())

            cur.execute(
                "UPDATE jdm_rules SET active = FALSE WHERE rule_set = %s AND active = TRUE",
                (rule_set,),
            )
            cur.execute(
                """
                INSERT INTO jdm_rules (rule_set, version, jdm_json, active)
                VALUES (%s, 1, %s, TRUE)
                ON CONFLICT DO NOTHING
                """,
                (rule_set, json.dumps(jdm_json)),
            )
            logger.info("Seeded rule %s from %s", rule_set, filename)
    conn.commit()


if __name__ == "__main__":
    conn = get_connection()
    try:
        seed_rules(conn, RULES_DIR)
    finally:
        conn.close()
