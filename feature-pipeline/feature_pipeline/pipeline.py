import json
import logging

import redis as redis_lib
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from feature_pipeline.config import PipelineConfig
from feature_pipeline.enrichment import enrich_with_segment, load_segment_ref
from feature_pipeline.schema import FT_EVENT_SCHEMA
from feature_pipeline.sinks import push_to_feast, write_to_kafka, write_to_offline
from feature_pipeline.stateless_features import compute_stateless
from feature_pipeline.windowed_agg import fetch_windows, update_windows

logger = logging.getLogger(__name__)


def build_spark_session(config: PipelineConfig) -> SparkSession:
    endpoint_no_scheme = config.s3a_endpoint
    return (
        SparkSession.builder
        .appName("ft-feature-pipeline")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint_no_scheme)
        .config("spark.hadoop.fs.s3a.access.key", config.minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", config.minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )


def make_foreach_batch_fn(config: PipelineConfig, segment_df: DataFrame):
    """Return the foreachBatch function closed over config and segment reference."""
    from confluent_kafka import Producer

    kafka_producer = Producer({"bootstrap.servers": config.kafka_bootstrap_servers})
    redis_client = redis_lib.Redis(host=config.redis_host, port=config.redis_port, decode_responses=False)

    def _try_get_feast_store():
        try:
            from feast import FeatureStore
            return FeatureStore(repo_path="feast_repo/")
        except Exception as exc:
            logger.warning("Feast store unavailable: %s — skipping online push", exc)
            return None

    feast_store = _try_get_feast_store()

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return

        logger.info("Processing batch %d", batch_id)

        enriched = enrich_with_segment(compute_stateless(batch_df), segment_df)

        rows = enriched.collect()
        update_windows(
            [row.asDict() for row in rows],
            redis_client,
        )

        window_data: list[dict] = []
        for row in rows:
            agg = fetch_windows(row["debit_customer"], redis_client)
            record = row.asDict()
            record.update(agg)
            window_data.append(record)

        spark = batch_df.sparkSession
        feature_df = spark.createDataFrame(window_data)

        write_to_kafka(feature_df, kafka_producer, config.kafka_topic_features)

        if feast_store is not None:
            push_to_feast(feature_df, feast_store)

        write_to_offline(feature_df, config.offline_path)

    return process_batch


def run_pipeline(config: PipelineConfig) -> None:
    spark = build_spark_session(config)
    spark.sparkContext.setLogLevel("WARN")

    segment_df = load_segment_ref(spark, config.segment_ref_path)

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.kafka_topic_raw)
        .option("startingOffsets", "latest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), FT_EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withWatermark("f3_time", config.watermark_duration)
    )

    process_batch = make_foreach_batch_fn(config, segment_df)

    query = (
        raw_stream.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", config.checkpoint_path)
        .trigger(processingTime=config.trigger_interval)
        .start()
    )

    logger.info("Feature pipeline started. Awaiting termination.")
    query.awaitTermination()
