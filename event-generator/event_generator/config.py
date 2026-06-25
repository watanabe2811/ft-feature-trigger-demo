import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()


@dataclass
class GeneratorConfig:
    bootstrap_servers: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    topic: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC_RAW", "ft-raw-events"))
    tps: int = 50
    num_customers: int = 200
    currencies: list[str] = field(default_factory=lambda: ["VND", "USD", "EUR"])
    currency_weights: list[float] = field(default_factory=lambda: [0.7, 0.2, 0.1])
