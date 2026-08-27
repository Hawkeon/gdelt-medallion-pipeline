"""Integration tests: MinIO testcontainers fixture (S3-compatible Bronze target)."""
import boto3
from botocore.client import Config

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"


def _s3(endpoint_url: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(signature_version="s3v4"),
    )


def test_minio_accepts_bucket_and_object_roundtrip(minio):
    s3 = _s3(minio)
    # distinct bucket: other integration tests share the session MinIO and
    # may already have created "bronze"
    s3.create_bucket(Bucket="bronze-roundtrip")
    s3.put_object(Bucket="bronze-roundtrip", Key="batch_ts=2026/ping.txt", Body=b"pong")
    body = s3.get_object(Bucket="bronze-roundtrip", Key="batch_ts=2026/ping.txt")[
        "Body"
    ].read()
    assert body == b"pong"
