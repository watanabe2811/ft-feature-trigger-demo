from pyspark.sql.types import (
    DecimalType,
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
