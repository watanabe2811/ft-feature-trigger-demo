import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

logger = logging.getLogger(__name__)

SEGMENT_SCHEMA = StructType([
    StructField("customer_id", StringType(), nullable=False),
    StructField("segment", StringType(), nullable=False),
])


def load_segment_ref(spark: SparkSession, minio_path: str) -> DataFrame:
    """Load the customer_segment reference parquet from MinIO as a broadcast-ready DataFrame."""
    df = spark.read.schema(SEGMENT_SCHEMA).parquet(minio_path)
    df.cache()
    logger.info("Loaded segment reference from %s", minio_path)
    return df


def enrich_with_segment(df: DataFrame, segment_df: DataFrame) -> DataFrame:
    """Left-join df with segment reference; missing customers get segment='MASS'."""
    segment_broadcast = F.broadcast(
        segment_df.select(
            F.col("customer_id"),
            F.col("segment").alias("customer_segment"),
        )
    )
    return (
        df.join(segment_broadcast, df["debit_customer"] == segment_broadcast["customer_id"], "left")
        .withColumn(
            "customer_segment",
            F.coalesce(F.col("customer_segment"), F.lit("MASS")),
        )
        .drop("customer_id")
    )
