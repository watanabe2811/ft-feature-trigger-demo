from datetime import timedelta

from feast import FeatureView, Field
from feast.types import String, Float64, Int64, Bool, Float32

from feast_repo.entities import debit_customer
from feast_repo.push_sources import ft_push_source

ft_features_view = FeatureView(
    name="ft_features",
    entities=[debit_customer],
    ttl=timedelta(days=7),
    schema=[
        Field(name="amount", dtype=Float64),
        Field(name="ccy", dtype=String),
        Field(name="is_high_value", dtype=Bool),
        Field(name="hour_of_day", dtype=Int64),
        Field(name="txn_count_1h", dtype=Int64),
        Field(name="txn_count_24h", dtype=Int64),
        Field(name="sum_amount_24h", dtype=Float64),
        Field(name="avg_amount_7d", dtype=Float64),
        Field(name="distinct_credit_customers_24h", dtype=Int64),
        Field(name="customer_segment", dtype=String),
    ],
    source=ft_push_source,
    online=True,
)
