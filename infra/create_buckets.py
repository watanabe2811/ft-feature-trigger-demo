import logging
import os
import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

BUCKETS = ["warehouse", "checkpoints", "segment-ref"]


def get_s3_client() -> boto3.client:
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        region_name="us-east-1",
    )


def create_buckets(s3: boto3.client, buckets: list[str]) -> None:
    for bucket in buckets:
        try:
            s3.create_bucket(Bucket=bucket)
            logger.info("Created bucket: %s", bucket)
        except ClientError as exc:
            code = exc.response["Error"]["Code"]
            if code in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                logger.info("Bucket already exists: %s", bucket)
            else:
                logger.error("Failed to create bucket %s: %s", bucket, exc)
                raise


if __name__ == "__main__":
    s3 = get_s3_client()
    create_buckets(s3, BUCKETS)
