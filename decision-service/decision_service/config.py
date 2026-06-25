import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()


@dataclass
class DecisionServiceConfig:
    kafka_bootstrap_servers: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    kafka_topic_features: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC_FEATURES", "cust-features"))
    kafka_topic_decision: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC_DECISION", "feature-decision"))
    kafka_topic_audit: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC_AUDIT", "feature-audit"))
    kafka_consumer_group: str = "decision-service"
    postgres_host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    postgres_port: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    postgres_db: str = field(default_factory=lambda: os.getenv("POSTGRES_DB", "ftdemo"))
    postgres_user: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "ftdemo"))
    postgres_password: str = field(default_factory=lambda: os.getenv("POSTGRES_PASSWORD", "ftdemo"))
    rule_reload_interval_sec: int = 10
