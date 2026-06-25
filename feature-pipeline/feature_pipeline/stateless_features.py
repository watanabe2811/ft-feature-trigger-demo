from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

# Static VND-equivalent exchange rates for demo
_VND_RATES = {
    "VND": 1,
    "USD": 25_000,
    "EUR": 27_000,
}
_HIGH_VALUE_THRESHOLD = 100_000_000


def compute_stateless(df: DataFrame) -> DataFrame:
    """Add ingestion_ts, is_high_value, and hour_of_day to a FT event DataFrame."""
    vnd_amount = (
        F.when(F.col("ccy") == F.lit("USD"), F.col("amount").cast(DecimalType(28, 2)) * F.lit(_VND_RATES["USD"]))
        .when(F.col("ccy") == F.lit("EUR"), F.col("amount").cast(DecimalType(28, 2)) * F.lit(_VND_RATES["EUR"]))
        .otherwise(F.col("amount").cast(DecimalType(28, 2)))
    )

    return (
        df
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("vnd_equivalent", vnd_amount)
        .withColumn("is_high_value", F.col("vnd_equivalent") > F.lit(_HIGH_VALUE_THRESHOLD))
        .withColumn("hour_of_day", F.hour(F.col("f3_time")))
        .drop("vnd_equivalent")
    )
