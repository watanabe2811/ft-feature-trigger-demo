import io
from unittest.mock import MagicMock, patch, call
import pandas as pd
import pytest

from infra.create_buckets import create_buckets, get_s3_client
from infra.create_topics import create_topics, wait_for_kafka, TOPICS
from infra.upload_segment_ref import generate_segment_df, upload_parquet_to_minio, NUM_CUSTOMERS, SEGMENTS


# ── create_buckets ────────────────────────────────────────────────────────────

class TestCreateBuckets:
    def test_creates_all_buckets(self):
        s3 = MagicMock()
        create_buckets(s3, ["bucket-a", "bucket-b"])
        assert s3.create_bucket.call_count == 2
        s3.create_bucket.assert_any_call(Bucket="bucket-a")
        s3.create_bucket.assert_any_call(Bucket="bucket-b")

    def test_skips_existing_bucket(self):
        from botocore.exceptions import ClientError
        s3 = MagicMock()
        error_response = {"Error": {"Code": "BucketAlreadyOwnedByYou", "Message": ""}}
        s3.create_bucket.side_effect = ClientError(error_response, "CreateBucket")
        create_buckets(s3, ["existing"])
        s3.create_bucket.assert_called_once_with(Bucket="existing")

    def test_raises_on_unexpected_error(self):
        from botocore.exceptions import ClientError
        s3 = MagicMock()
        error_response = {"Error": {"Code": "AccessDenied", "Message": ""}}
        s3.create_bucket.side_effect = ClientError(error_response, "CreateBucket")
        with pytest.raises(ClientError):
            create_buckets(s3, ["bucket"])

    def test_get_s3_client_returns_client(self):
        with patch("infra.create_buckets.boto3.client") as mock_client:
            mock_client.return_value = MagicMock()
            client = get_s3_client()
            assert client is not None
            mock_client.assert_called_once()


# ── create_topics ─────────────────────────────────────────────────────────────

class TestCreateTopics:
    def _make_admin(self, existing_topics: list[str]):
        admin = MagicMock()
        topic_metadata = {t: MagicMock() for t in existing_topics}
        admin.list_topics.return_value = MagicMock(topics=topic_metadata)
        future = MagicMock()
        future.result.return_value = None
        admin.create_topics.return_value = {t: future for t in TOPICS if t not in existing_topics}
        return admin

    def test_creates_missing_topics(self):
        with patch("infra.create_topics.AdminClient") as MockAdmin:
            admin = self._make_admin([])
            MockAdmin.return_value = admin
            create_topics("localhost:9092", TOPICS)
            assert admin.create_topics.called
            created = [nt.topic for nt in admin.create_topics.call_args[0][0]]
            assert set(created) == set(TOPICS)

    def test_skips_existing_topics(self):
        with patch("infra.create_topics.AdminClient") as MockAdmin:
            admin = self._make_admin(TOPICS)
            MockAdmin.return_value = admin
            create_topics("localhost:9092", TOPICS)
            admin.create_topics.assert_not_called()

    def test_raises_on_creation_failure(self):
        with patch("infra.create_topics.AdminClient") as MockAdmin:
            admin = self._make_admin([])
            future = MagicMock()
            future.result.side_effect = Exception("creation failed")
            admin.create_topics.return_value = {"ft-raw-events": future}
            MockAdmin.return_value = admin
            with pytest.raises(Exception, match="creation failed"):
                create_topics("localhost:9092", ["ft-raw-events"])

    def test_topics_constant_contains_all_required(self):
        required = {"ft-raw-events", "cust-features", "feature-decision", "feature-audit"}
        assert required.issubset(set(TOPICS))

    def test_wait_for_kafka_succeeds(self):
        with patch("infra.create_topics.AdminClient") as MockAdmin:
            admin = MagicMock()
            admin.list_topics.return_value = MagicMock(topics={})
            MockAdmin.return_value = admin
            wait_for_kafka("localhost:9092", retries=3, delay=0.0)

    def test_wait_for_kafka_raises_after_retries(self):
        with patch("infra.create_topics.AdminClient") as MockAdmin:
            admin = MagicMock()
            admin.list_topics.side_effect = Exception("connection refused")
            MockAdmin.return_value = admin
            with pytest.raises(RuntimeError, match="did not become ready"):
                wait_for_kafka("localhost:9092", retries=2, delay=0.0)


# ── upload_segment_ref ────────────────────────────────────────────────────────

class TestUploadSegmentRef:
    def test_generate_segment_df_row_count(self):
        df = generate_segment_df()
        assert len(df) == NUM_CUSTOMERS

    def test_generate_segment_df_columns(self):
        df = generate_segment_df()
        assert set(df.columns) == {"customer_id", "segment"}

    def test_generate_segment_df_segments_valid(self):
        df = generate_segment_df()
        assert set(df["segment"].unique()).issubset(set(SEGMENTS))

    def test_generate_segment_df_customer_ids_unique(self):
        df = generate_segment_df()
        assert df["customer_id"].nunique() == NUM_CUSTOMERS

    def test_generate_segment_df_deterministic(self):
        df1 = generate_segment_df()
        df2 = generate_segment_df()
        pd.testing.assert_frame_equal(df1, df2)

    def test_upload_parquet_calls_put_object(self):
        s3 = MagicMock()
        df = pd.DataFrame({"customer_id": ["c001"], "segment": ["MASS"]})
        upload_parquet_to_minio(df, "segment-ref", "customer_segment.parquet", s3)
        s3.put_object.assert_called_once()
        kwargs = s3.put_object.call_args[1]
        assert kwargs["Bucket"] == "segment-ref"
        assert kwargs["Key"] == "customer_segment.parquet"
        assert len(kwargs["Body"]) > 0

    def test_generate_all_segments_represented(self):
        df = generate_segment_df(num_customers=300)
        assert set(df["segment"].unique()) == set(SEGMENTS)
