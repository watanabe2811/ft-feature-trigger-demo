import json
import time
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch, call

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType, DecimalType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)

from feature_pipeline.enrichment import enrich_with_segment, load_segment_ref, SEGMENT_SCHEMA
from feature_pipeline.schema import FT_EVENT_SCHEMA, FEATURE_OUTPUT_SCHEMA
from feature_pipeline.sinks import (
    _serialize, write_to_kafka, write_to_offline, push_to_feast, FEATURE_COLUMNS,
)
from feature_pipeline.stateless_features import compute_stateless, _HIGH_VALUE_THRESHOLD, _VND_RATES
from feature_pipeline.windowed_agg import (
    fetch_windows, fetch_windows_batch, update_windows,
    _sum_from_entries, _avg_from_entries, _epoch_ms,
)
from feature_pipeline.config import PipelineConfig


# ── schema ────────────────────────────────────────────────────────────────────

class TestSchema:
    def test_ft_event_schema_fields(self):
        field_names = {f.name for f in FT_EVENT_SCHEMA.fields}
        expected = {"ft_id", "credit_customer", "credit_account", "debit_customer", "debit_account", "amount", "ccy", "f3_time"}
        assert field_names == expected

    def test_amount_is_decimal_type(self):
        amount_field = next(f for f in FT_EVENT_SCHEMA.fields if f.name == "amount")
        assert isinstance(amount_field.dataType, DecimalType)
        assert amount_field.dataType.precision == 18
        assert amount_field.dataType.scale == 2

    def test_f3_time_is_timestamp(self):
        f3_field = next(f for f in FT_EVENT_SCHEMA.fields if f.name == "f3_time")
        assert isinstance(f3_field.dataType, TimestampType)

    def test_feature_output_schema_has_windowed_fields(self):
        names = {f.name for f in FEATURE_OUTPUT_SCHEMA.fields}
        for field in ("txn_count_1h", "txn_count_24h", "sum_amount_24h", "avg_amount_7d", "distinct_credit_customers_24h"):
            assert field in names

    def test_feature_output_schema_counts_are_long(self):
        by_name = {f.name: f.dataType for f in FEATURE_OUTPUT_SCHEMA.fields}
        assert isinstance(by_name["txn_count_1h"], LongType)
        assert isinstance(by_name["txn_count_24h"], LongType)
        assert isinstance(by_name["distinct_credit_customers_24h"], LongType)

    def test_feature_output_schema_sums_are_double(self):
        by_name = {f.name: f.dataType for f in FEATURE_OUTPUT_SCHEMA.fields}
        assert isinstance(by_name["sum_amount_24h"], DoubleType)
        assert isinstance(by_name["avg_amount_7d"], DoubleType)


# ── stateless features ────────────────────────────────────────────────────────

def _make_ft_df(spark: SparkSession, rows: list[dict]):
    schema = StructType([
        StructField("ft_id", StringType()),
        StructField("credit_customer", StringType()),
        StructField("credit_account", StringType()),
        StructField("debit_customer", StringType()),
        StructField("debit_account", StringType()),
        StructField("amount", DecimalType(18, 2)),
        StructField("ccy", StringType()),
        StructField("f3_time", TimestampType()),
    ])
    from pyspark.sql import Row
    spark_rows = [Row(**r) for r in rows]
    return spark.createDataFrame(spark_rows, schema=schema)


class TestStatelessFeatures:
    def _base_row(self, amount_str: str, ccy: str) -> dict:
        return {
            "ft_id": "id1",
            "credit_customer": "c001",
            "credit_account": "CA001",
            "debit_customer": "d001",
            "debit_account": "DA001",
            "amount": Decimal(amount_str),
            "ccy": ccy,
            "f3_time": datetime(2024, 6, 15, 14, 30, 0, tzinfo=timezone.utc),
        }

    def test_adds_ingestion_ts(self, spark: SparkSession):
        df = _make_ft_df(spark, [self._base_row("1000.00", "VND")])
        result = compute_stateless(df)
        assert "ingestion_ts" in result.columns

    def test_hour_of_day_extracted(self, spark: SparkSession):
        df = _make_ft_df(spark, [self._base_row("1000.00", "VND")])
        result = compute_stateless(df).collect()[0]
        assert result["hour_of_day"] == 14

    def test_is_high_value_vnd_above_threshold(self, spark: SparkSession):
        df = _make_ft_df(spark, [self._base_row("200000000.00", "VND")])
        result = compute_stateless(df).collect()[0]
        assert result["is_high_value"] is True

    def test_is_high_value_vnd_below_threshold(self, spark: SparkSession):
        df = _make_ft_df(spark, [self._base_row("50000000.00", "VND")])
        result = compute_stateless(df).collect()[0]
        assert result["is_high_value"] is False

    def test_is_high_value_usd_above_threshold(self, spark: SparkSession):
        # 5000 USD * 25000 = 125,000,000 VND > 100M threshold
        df = _make_ft_df(spark, [self._base_row("5000.00", "USD")])
        result = compute_stateless(df).collect()[0]
        assert result["is_high_value"] is True

    def test_is_high_value_usd_below_threshold(self, spark: SparkSession):
        # 1 USD * 25000 = 25,000 VND < 100M threshold
        df = _make_ft_df(spark, [self._base_row("1.00", "USD")])
        result = compute_stateless(df).collect()[0]
        assert result["is_high_value"] is False

    def test_is_high_value_eur_above_threshold(self, spark: SparkSession):
        # 4000 EUR * 27000 = 108,000,000 VND > 100M threshold
        df = _make_ft_df(spark, [self._base_row("4000.00", "EUR")])
        result = compute_stateless(df).collect()[0]
        assert result["is_high_value"] is True

    def test_is_high_value_eur_below_threshold(self, spark: SparkSession):
        # 1 EUR * 27000 = 27,000 VND < 100M threshold
        df = _make_ft_df(spark, [self._base_row("1.00", "EUR")])
        result = compute_stateless(df).collect()[0]
        assert result["is_high_value"] is False

    def test_vnd_rate_is_1(self):
        assert _VND_RATES["VND"] == 1

    def test_high_value_threshold(self):
        assert _HIGH_VALUE_THRESHOLD == 100_000_000

    def test_no_vnd_equivalent_in_output(self, spark: SparkSession):
        df = _make_ft_df(spark, [self._base_row("1000.00", "VND")])
        result = compute_stateless(df)
        assert "vnd_equivalent" not in result.columns


# ── windowed aggregation ──────────────────────────────────────────────────────

class MockRedisPipeline:
    def __init__(self, store: "MockRedis"):
        self._store = store
        self._cmds: list[tuple] = []

    def zadd(self, name, mapping):
        self._cmds.append(("zadd", name, mapping))
        return self

    def zcount(self, name, min_val, max_val):
        self._cmds.append(("zcount", name, min_val, max_val))
        return self

    def zrangebyscore(self, name, min_val, max_val):
        self._cmds.append(("zrangebyscore", name, min_val, max_val))
        return self

    def zremrangebyscore(self, name, min_val, max_val):
        self._cmds.append(("zremrangebyscore", name, min_val, max_val))
        return self

    def pfadd(self, name, *values):
        self._cmds.append(("pfadd", name, values))
        return self

    def pfcount(self, *names):
        self._cmds.append(("pfcount", names))
        return self

    def expire(self, name, seconds):
        self._cmds.append(("expire", name, seconds))
        return self

    def execute(self):
        results = []
        for cmd in self._cmds:
            op = cmd[0]
            if op == "zadd":
                results.append(self._store.zadd(cmd[1], cmd[2]))
            elif op == "zcount":
                results.append(self._store.zcount(cmd[1], cmd[2], cmd[3]))
            elif op == "zrangebyscore":
                results.append(self._store.zrangebyscore(cmd[1], cmd[2], cmd[3]))
            elif op == "zremrangebyscore":
                results.append(self._store.zremrangebyscore(cmd[1], cmd[2], cmd[3]))
            elif op == "pfadd":
                results.append(self._store.pfadd(cmd[1], *cmd[2]))
            elif op == "pfcount":
                results.append(self._store.pfcount(*cmd[1]))
            elif op == "expire":
                results.append(self._store.expire(cmd[1], cmd[2]))
        return results


class MockRedis:
    def __init__(self):
        self._zsets: dict[str, dict] = {}
        self._hlls: dict[str, set] = {}
        self._expiry: dict[str, int] = {}

    def zadd(self, name: str, mapping: dict) -> None:
        if name not in self._zsets:
            self._zsets[name] = {}
        self._zsets[name].update(mapping)

    def zrangebyscore(self, name: str, min: float, max: float) -> list:
        if name not in self._zsets:
            return []
        result = []
        for member, score in self._zsets[name].items():
            lo = float("-inf") if min == "-inf" else float(min)
            hi = float("+inf") if max == "+inf" else float(max)
            if lo <= score <= hi:
                result.append(member.encode() if isinstance(member, str) else member)
        return result

    def zcount(self, name: str, min: float, max: float) -> int:
        if name not in self._zsets:
            return 0
        lo = float("-inf") if min == "-inf" else float(min)
        hi = float("+inf") if max == "+inf" else float(max)
        return sum(1 for score in self._zsets[name].values() if lo <= score <= hi)

    def zremrangebyscore(self, name: str, min: float, max: float) -> None:
        if name not in self._zsets:
            return
        lo = float("-inf") if min == "-inf" else float(min)
        hi = float("+inf") if max == "+inf" else float(max)
        self._zsets[name] = {m: s for m, s in self._zsets[name].items() if not (lo <= s <= hi)}

    def pfadd(self, name: str, *values: str) -> int:
        if name not in self._hlls:
            self._hlls[name] = set()
        before = len(self._hlls[name])
        self._hlls[name].update(values)
        return int(len(self._hlls[name]) != before)

    def pfcount(self, *names: str) -> int:
        total: set = set()
        for name in names:
            total.update(self._hlls.get(name, set()))
        return len(total)

    def expire(self, name: str, seconds: int) -> None:
        self._expiry[name] = seconds

    def pipeline(self, transaction: bool = True) -> MockRedisPipeline:
        return MockRedisPipeline(self)


class TestWindowedAgg:
    def _row(self, customer: str, credit: str, amount: float, ts_offset_sec: int = 0) -> dict:
        ts = datetime.fromtimestamp(time.time() - ts_offset_sec, tz=timezone.utc)
        return {
            "ft_id": f"id-{ts_offset_sec}",
            "debit_customer": customer,
            "credit_customer": credit,
            "amount": Decimal(str(amount)),
            "f3_time": ts,
        }

    def test_update_and_fetch_txn_count_1h(self):
        redis = MockRedis()
        rows = [self._row("c001", "c002", 1000.0, 0) for _ in range(3)]
        update_windows(rows, redis)
        agg = fetch_windows("c001", redis)
        assert agg["txn_count_1h"] == 3

    def test_update_and_fetch_txn_count_24h(self):
        redis = MockRedis()
        rows = [self._row("c001", "c002", 1000.0, 0) for _ in range(5)]
        update_windows(rows, redis)
        agg = fetch_windows("c001", redis)
        assert agg["txn_count_24h"] == 5

    def test_sum_amount_24h(self):
        redis = MockRedis()
        rows = [
            self._row("c001", "c002", 1000.0, 0),
            self._row("c001", "c002", 2000.0, 1),
        ]
        update_windows(rows, redis)
        agg = fetch_windows("c001", redis)
        assert abs(agg["sum_amount_24h"] - 3000.0) < 0.01

    def test_distinct_credit_customers_24h(self):
        redis = MockRedis()
        rows = [
            self._row("c001", "credit_a", 1000.0, 0),
            self._row("c001", "credit_b", 1000.0, 1),
            self._row("c001", "credit_a", 1000.0, 2),
        ]
        update_windows(rows, redis)
        agg = fetch_windows("c001", redis)
        assert agg["distinct_credit_customers_24h"] == 2

    def test_avg_amount_7d(self):
        redis = MockRedis()
        rows = [
            self._row("c001", "c002", 1000.0, 0),
            self._row("c001", "c002", 3000.0, 100),
        ]
        update_windows(rows, redis)
        agg = fetch_windows("c001", redis)
        assert abs(agg["avg_amount_7d"] - 2000.0) < 0.01

    def test_empty_customer_returns_zeros(self):
        redis = MockRedis()
        agg = fetch_windows("unknown_customer", redis)
        assert agg["txn_count_1h"] == 0
        assert agg["txn_count_24h"] == 0
        assert agg["sum_amount_24h"] == 0.0
        assert agg["avg_amount_7d"] == 0.0
        assert agg["distinct_credit_customers_24h"] == 0

    def test_expire_is_called(self):
        redis = MockRedis()
        rows = [self._row("c001", "c002", 500.0, 0)]
        update_windows(rows, redis)
        assert len(redis._expiry) > 0

    def test_expire_deduped_for_same_customer(self):
        """expire and zremrangebyscore run only once per unique customer per batch."""
        redis = MockRedis()
        pipe = MagicMock(wraps=redis.pipeline())
        redis.pipeline = MagicMock(return_value=pipe)
        rows = [self._row("c001", "c002", 100.0, i) for i in range(5)]
        update_windows(rows, redis)
        expire_calls = [c for c in pipe.expire.call_args_list if "txn:c001:ts" in str(c)]
        assert len(expire_calls) <= 1

    def test_fetch_windows_batch_multiple_customers(self):
        redis = MockRedis()
        rows_c1 = [self._row("c001", "c002", 1000.0, 0) for _ in range(3)]
        rows_c2 = [self._row("c002", "c001", 500.0, 0) for _ in range(7)]
        update_windows(rows_c1 + rows_c2, redis)
        agg = fetch_windows_batch(["c001", "c002"], redis)
        assert agg["c001"]["txn_count_24h"] == 3
        assert agg["c002"]["txn_count_24h"] == 7

    def test_fetch_windows_batch_empty_list(self):
        redis = MockRedis()
        result = fetch_windows_batch([], redis)
        assert result == {}

    def test_fetch_windows_batch_deduplicates_hll_across_hours(self):
        redis = MockRedis()
        rows = [
            self._row("c001", "credit_x", 100.0, 0),
            self._row("c001", "credit_y", 100.0, 0),
            self._row("c001", "credit_x", 100.0, 0),
        ]
        update_windows(rows, redis)
        agg = fetch_windows_batch(["c001"], redis)
        assert agg["c001"]["distinct_credit_customers_24h"] == 2

    def test_sum_from_entries_empty(self):
        assert _sum_from_entries([]) == 0.0

    def test_avg_from_entries_empty(self):
        assert _avg_from_entries([]) == 0.0

    def test_sum_from_entries_bytes(self):
        entries = [b"1234567890123:id1:500.0", b"1234567890124:id2:300.5"]
        result = _sum_from_entries(entries)
        assert abs(result - 800.5) < 0.01

    def test_avg_from_entries_bytes(self):
        entries = [b"1234567890123:id1:200.0", b"1234567890124:id2:400.0"]
        result = _avg_from_entries(entries)
        assert abs(result - 300.0) < 0.01

    def test_sum_from_entries_malformed_skipped(self):
        entries = [b"no_colon_at_all", b"1234567890123:id1:500.0"]
        result = _sum_from_entries(entries)
        assert abs(result - 500.0) < 0.01

    def test_avg_from_entries_malformed_skipped(self):
        entries = [b"notanumber", b"1234567890123:id1:600.0"]
        result = _avg_from_entries(entries)
        assert abs(result - 600.0) < 0.01

    def test_epoch_ms_from_datetime(self):
        dt = datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
        ms = _epoch_ms(dt)
        assert ms == pytest.approx(1704067200000.0, abs=1000)

    def test_epoch_ms_from_numeric(self):
        result = _epoch_ms(1704067200000.0)
        assert result == 1704067200000.0

    def test_update_windows_uses_pipeline(self):
        """update_windows must call pipeline().execute() not individual commands."""
        redis = MockRedis()
        called_pipeline = []
        original_pipeline = redis.pipeline

        def tracking_pipeline(transaction=True):
            p = original_pipeline(transaction=transaction)
            called_pipeline.append(p)
            return p

        redis.pipeline = tracking_pipeline
        rows = [self._row("c001", "c002", 100.0, 0)]
        update_windows(rows, redis)
        assert len(called_pipeline) == 1


# ── enrichment ────────────────────────────────────────────────────────────────

class TestEnrichment:
    def _seg_df(self, spark: SparkSession):
        rows = [
            ("debit_customer_001", "PRIORITY"),
            ("debit_customer_002", "SME"),
            ("debit_customer_003", "MASS"),
        ]
        return spark.createDataFrame(rows, schema=SEGMENT_SCHEMA)

    def _ft_df(self, spark: SparkSession):
        schema = StructType([
            StructField("debit_customer", StringType()),
            StructField("ccy", StringType()),
        ])
        return spark.createDataFrame([
            ("debit_customer_001", "VND"),
            ("debit_customer_002", "USD"),
            ("debit_customer_999", "EUR"),
        ], schema=schema)

    def test_enrich_adds_customer_segment(self, spark: SparkSession):
        ft = self._ft_df(spark)
        seg = self._seg_df(spark)
        result = enrich_with_segment(ft, seg).collect()
        segs = {r["debit_customer"]: r["customer_segment"] for r in result}
        assert segs["debit_customer_001"] == "PRIORITY"
        assert segs["debit_customer_002"] == "SME"

    def test_enrich_missing_customer_defaults_to_mass(self, spark: SparkSession):
        ft = self._ft_df(spark)
        seg = self._seg_df(spark)
        result = enrich_with_segment(ft, seg).collect()
        segs = {r["debit_customer"]: r["customer_segment"] for r in result}
        assert segs["debit_customer_999"] == "MASS"

    def test_enrich_does_not_add_customer_id_column(self, spark: SparkSession):
        ft = self._ft_df(spark)
        seg = self._seg_df(spark)
        result = enrich_with_segment(ft, seg)
        assert "customer_id" not in result.columns

    def test_load_segment_ref_uses_explicit_schema(self, spark: SparkSession, tmp_path):
        import pandas as pd
        import pyarrow as pa
        import pyarrow.parquet as pq
        df_pd = pd.DataFrame({"customer_id": ["c1"], "segment": ["MASS"]})
        pq.write_table(pa.Table.from_pandas(df_pd), str(tmp_path / "seg.parquet"))
        df = load_segment_ref(spark, str(tmp_path / "seg.parquet"))
        assert set(df.columns) == {"customer_id", "segment"}

    def test_load_segment_ref_caches_dataframe(self, spark: SparkSession, tmp_path):
        import pandas as pd
        import pyarrow as pa
        import pyarrow.parquet as pq
        df_pd = pd.DataFrame({"customer_id": ["c1"], "segment": ["MASS"]})
        pq.write_table(pa.Table.from_pandas(df_pd), str(tmp_path / "seg.parquet"))
        df = load_segment_ref(spark, str(tmp_path / "seg.parquet"))
        assert df.storageLevel.useMemory or df.storageLevel.useDisk or df.is_cached


# ── sinks ─────────────────────────────────────────────────────────────────────

class TestSinks:
    def _feature_df(self, spark: SparkSession):
        schema = StructType([
            StructField("debit_customer", StringType()),
            StructField("amount", DecimalType(18, 2)),
            StructField("ccy", StringType()),
            StructField("is_high_value", BooleanType()),
            StructField("hour_of_day", IntegerType()),
            StructField("txn_count_1h", LongType()),
            StructField("txn_count_24h", LongType()),
            StructField("sum_amount_24h", DecimalType(18, 2)),
            StructField("avg_amount_7d", DecimalType(18, 2)),
            StructField("distinct_credit_customers_24h", LongType()),
            StructField("customer_segment", StringType()),
            StructField("f3_time", TimestampType()),
        ])
        row = (
            "c001", Decimal("10000.00"), "VND", False, 10,
            2, 5, Decimal("50000.00"), Decimal("10000.00"), 3, "MASS",
            datetime(2024, 6, 15, 10, 0, 0, tzinfo=timezone.utc),
        )
        return spark.createDataFrame([row], schema=schema)

    def test_write_to_kafka_calls_produce(self, spark: SparkSession):
        producer = MagicMock()
        df = self._feature_df(spark)
        write_to_kafka(df, producer, "cust-features")
        assert producer.produce.called
        call_kwargs = producer.produce.call_args[1]
        assert call_kwargs["key"] == b"c001"

    def test_write_to_kafka_value_is_valid_json(self, spark: SparkSession):
        producer = MagicMock()
        df = self._feature_df(spark)
        write_to_kafka(df, producer, "cust-features")
        value_bytes = producer.produce.call_args[1]["value"]
        parsed = json.loads(value_bytes)
        assert parsed["debit_customer"] == "c001"

    def test_write_to_kafka_producer_flushed(self, spark: SparkSession):
        producer = MagicMock()
        df = self._feature_df(spark)
        write_to_kafka(df, producer, "cust-features")
        producer.flush.assert_called_once()

    def test_push_to_feast_calls_store_push(self, spark: SparkSession):
        store = MagicMock()
        df = self._feature_df(spark)
        push_to_feast(df, store)
        store.push.assert_called_once()
        call_args = store.push.call_args
        assert call_args[0][0] == "ft_push_source"

    def test_write_to_offline_writes_parquet(self, spark: SparkSession, tmp_path):
        df = self._feature_df(spark)
        offline_path = str(tmp_path / "offline")
        write_to_offline(df, offline_path)
        import os
        assert os.path.exists(offline_path)

    def test_serialize_decimal(self):
        assert isinstance(_serialize(Decimal("123.45")), float)
        assert _serialize(Decimal("123.45")) == pytest.approx(123.45)

    def test_serialize_datetime(self):
        dt = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = _serialize(dt)
        assert isinstance(result, str)
        assert "2024" in result

    def test_serialize_passthrough(self):
        assert _serialize("hello") == "hello"
        assert _serialize(42) == 42
        assert _serialize(True) is True

    def test_feature_columns_complete(self):
        expected = {"debit_customer", "amount", "ccy", "is_high_value", "hour_of_day",
                    "txn_count_1h", "txn_count_24h", "sum_amount_24h", "avg_amount_7d",
                    "distinct_credit_customers_24h", "customer_segment", "f3_time"}
        assert set(FEATURE_COLUMNS) == expected


# ── config ────────────────────────────────────────────────────────────────────

class TestPipelineConfig:
    def test_default_watermark(self):
        config = PipelineConfig()
        assert config.watermark_duration == "24 hours"

    def test_segment_ref_path(self):
        config = PipelineConfig()
        assert config.segment_ref_path.startswith("s3a://")
        assert "customer_segment.parquet" in config.segment_ref_path

    def test_offline_path(self):
        config = PipelineConfig()
        assert config.offline_path.startswith("s3a://")

    def test_checkpoint_path(self):
        config = PipelineConfig()
        assert config.checkpoint_path.startswith("s3a://")

    def test_s3a_endpoint_strips_scheme(self):
        config = PipelineConfig()
        config.minio_endpoint = "http://localhost:9000"
        assert not config.s3a_endpoint.startswith("http://")
