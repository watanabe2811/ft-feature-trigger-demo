import io
import logging
import os
import random
import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

NUM_CUSTOMERS = 200
SEGMENTS = ["MASS", "PRIORITY", "SME"]
SEGMENT_WEIGHTS = [0.6, 0.2, 0.2]
RANDOM_SEED = 42


def generate_segment_df(num_customers: int = NUM_CUSTOMERS) -> pd.DataFrame:
    rng = random.Random(RANDOM_SEED)
    customer_ids = [f"debit_customer_{i:03d}" for i in range(1, num_customers + 1)]
    segments = rng.choices(SEGMENTS, weights=SEGMENT_WEIGHTS, k=num_customers)
    return pd.DataFrame({"customer_id": customer_ids, "segment": segments})


def upload_parquet_to_minio(df: pd.DataFrame, bucket: str, key: str, s3: boto3.client) -> None:
    table = pa.Table.from_pandas(df, schema=pa.schema([
        pa.field("customer_id", pa.string()),
        pa.field("segment", pa.string()),
    ]))
    buf = io.BytesIO()
    pq.write_table(table, buf)
    buf.seek(0)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
    logger.info("Uploaded %s rows to s3://%s/%s", len(df), bucket, key)


if __name__ == "__main__":
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        region_name="us-east-1",
    )
    df = generate_segment_df()
    upload_parquet_to_minio(df, "segment-ref", "customer_segment.parquet", s3)
