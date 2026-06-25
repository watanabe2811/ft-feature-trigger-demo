import json
import logging
from typing import Protocol

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

FEATURE_COLUMNS = [
    "debit_customer", "amount", "ccy", "is_high_value", "hour_of_day",
    "txn_count_1h", "txn_count_24h", "sum_amount_24h", "avg_amount_7d",
    "distinct_credit_customers_24h", "customer_segment", "f3_time",
]


class KafkaProducerProtocol(Protocol):
    def produce(self, topic: str, key: bytes, value: bytes, callback=None) -> None: ...
    def poll(self, timeout: float) -> int: ...
    def flush(self) -> None: ...


class FeastStoreProtocol(Protocol):
    def push(self, push_source_name: str, df, to) -> None: ...


def write_to_kafka(batch_df: DataFrame, producer: KafkaProducerProtocol, topic: str) -> None:
    """Produce each feature row as a JSON message to Kafka, keyed by debit_customer."""
    rows = batch_df.select(FEATURE_COLUMNS).collect()
    for row in rows:
        record = {k: _serialize(row[k]) for k in row.asDict()}
        producer.produce(
            topic,
            key=row["debit_customer"].encode("utf-8"),
            value=json.dumps(record).encode("utf-8"),
        )
    producer.flush()
    logger.info("Wrote %d feature rows to Kafka topic %s", len(rows), topic)


def push_to_feast(batch_df: DataFrame, store: FeastStoreProtocol, push_source_name: str = "ft_push_source") -> None:
    """Push feature vector to Feast online store (Redis) via PushSource."""
    import pandas as pd
    pandas_df = batch_df.select(FEATURE_COLUMNS).toPandas()
    pandas_df["amount"] = pandas_df["amount"].astype(float)
    store.push(push_source_name, pandas_df, to="online")
    logger.info("Pushed %d rows to Feast online store", len(pandas_df))


def write_to_offline(batch_df: DataFrame, offline_path: str) -> None:
    """Append feature rows to parquet on MinIO, partitioned by date extracted from f3_time."""
    (
        batch_df
        .select(FEATURE_COLUMNS)
        .withColumn("event_date", F.to_date(F.col("f3_time")))
        .write
        .mode("append")
        .partitionBy("event_date")
        .parquet(offline_path)
    )
    logger.info("Wrote batch to offline store at %s", offline_path)


def _serialize(value) -> object:
    """Convert Spark/Python types to JSON-safe equivalents."""
    from decimal import Decimal
    from datetime import datetime
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.isoformat()
    return value
