from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

FT_EVENT_SCHEMA = StructType([
    StructField("ft_id", StringType(), nullable=False),
    StructField("credit_customer", StringType(), nullable=False),
    StructField("credit_account", StringType(), nullable=False),
    StructField("debit_customer", StringType(), nullable=False),
    StructField("debit_account", StringType(), nullable=False),
    StructField("amount", DecimalType(18, 2), nullable=False),
    StructField("ccy", StringType(), nullable=False),
    StructField("f3_time", TimestampType(), nullable=False),
])

FEATURE_OUTPUT_SCHEMA = StructType([
    StructField("ft_id", StringType()),
    StructField("credit_customer", StringType()),
    StructField("credit_account", StringType()),
    StructField("debit_customer", StringType()),
    StructField("debit_account", StringType()),
    StructField("amount", DecimalType(18, 2)),
    StructField("ccy", StringType()),
    StructField("f3_time", TimestampType()),
    StructField("ingestion_ts", TimestampType()),
    StructField("is_high_value", BooleanType()),
    StructField("hour_of_day", IntegerType()),
    StructField("customer_segment", StringType()),
    StructField("txn_count_1h", LongType()),
    StructField("txn_count_24h", LongType()),
    StructField("sum_amount_24h", DoubleType()),
    StructField("avg_amount_7d", DoubleType()),
    StructField("distinct_credit_customers_24h", LongType()),
])
