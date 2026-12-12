"""Configuration for the ShopNova Silver Layer FastAPI service."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class APISettings:
    backend: str = os.getenv("SILVER_API_BACKEND", "parquet").lower()
    parquet_dir: Path = Path(os.getenv("SILVER_PARQUET_DIR", "data/silver_output"))
    iceberg_catalog: str = os.getenv("ICEBERG_CATALOG", "lake")
    iceberg_namespace: str = os.getenv("SILVER_NAMESPACE", "silver")
    iceberg_rest_uri: str = os.getenv("ICEBERG_REST_URI", "http://127.0.0.1:8181")
    s3_endpoint: str = os.getenv("S3_ENDPOINT", "http://127.0.0.1:9000")
    s3_access_key: str = os.getenv("AWS_ACCESS_KEY_ID", "admin")
    s3_secret_key: str = os.getenv("AWS_SECRET_ACCESS_KEY", "password")
    s3_region: str = os.getenv("AWS_REGION", "us-east-1")
    default_limit: int = 50
    max_limit: int = 1000
