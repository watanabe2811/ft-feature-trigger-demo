import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()


@dataclass
class PipelineConfig:
    kafka_bootstrap_servers: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    kafka_topic_raw: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC_RAW", "ft-raw-events"))
    kafka_topic_features: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC_FEATURES", "cust-features"))
    redis_host: str = field(default_factory=lambda: os.getenv("REDIS_HOST", "localhost"))
    redis_port: int = field(default_factory=lambda: int(os.getenv("REDIS_PORT", "6379")))
    minio_endpoint: str = field(default_factory=lambda: os.getenv("MINIO_ENDPOINT", "http://localhost:9000"))
    minio_access_key: str = field(default_factory=lambda: os.getenv("MINIO_ACCESS_KEY", "minioadmin"))
    minio_secret_key: str = field(default_factory=lambda: os.getenv("MINIO_SECRET_KEY", "minioadmin"))
    warehouse_bucket: str = field(default_factory=lambda: os.getenv("MINIO_WAREHOUSE_BUCKET", "warehouse"))
    segment_bucket: str = field(default_factory=lambda: os.getenv("MINIO_SEGMENT_BUCKET", "segment-ref"))
    checkpoint_bucket: str = field(default_factory=lambda: os.getenv("MINIO_CHECKPOINT_BUCKET", "checkpoints"))
    watermark_duration: str = "24 hours"
    trigger_interval: str = "30 seconds"

    @property
    def segment_ref_path(self) -> str:
        return f"s3a://{self.segment_bucket}/customer_segment.parquet"

    @property
    def offline_path(self) -> str:
        return f"s3a://{self.warehouse_bucket}/feature_log/"

    @property
    def checkpoint_path(self) -> str:
        return f"s3a://{self.checkpoint_bucket}/feature-pipeline/"

    @property
    def s3a_endpoint(self) -> str:
        return self.minio_endpoint.replace("http://", "").replace("https://", "")
