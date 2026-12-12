"""CLI entrypoint for running the ShopNova Silver Layer pipeline."""

import argparse
import json
import logging
import sys
from typing import List, Optional

from pyspark.sql import SparkSession
from src.orchestrator.pipeline import SilverPipelineOrchestrator


def build_spark(app_name: str = "ShopNova-Silver-Pipeline") -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="ShopNova Silver Layer Pipeline CLI")
    parser.add_argument(
        "--bronze-root",
        required=True,
        help="Root directory or S3 URI containing Bronze tables (e.g. data/bronze_import/data)",
    )
    parser.add_argument(
        "--datasets",
        default="customers,products,orders,order_items",
        help="Comma-separated list of datasets to process",
    )
    parser.add_argument(
        "--format",
        dest="source_format",
        default="json",
        help="Source format (json, csv, parquet, iceberg)",
    )
    parser.add_argument(
        "--since",
        default=None,
        help="Optional ingestion_date filter (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--storage-mode",
        choices=["iceberg", "parquet"],
        default="iceberg",
        help="Target storage backend: 'iceberg' (Docker/catalog) or 'parquet' (local)",
    )
    parser.add_argument(
        "--output-dir",
        default="data/silver_output",
        help="Output directory when --storage-mode=parquet",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    spark = build_spark()
    try:
        orchestrator = SilverPipelineOrchestrator(
            spark=spark,
            storage_mode=args.storage_mode,
            output_dir=args.output_dir,
        )
        datasets = [d.strip() for d in args.datasets.split(",") if d.strip()]
        summaries = orchestrator.run_all(
            bronze_root=args.bronze_root,
            datasets=datasets,
            source_format=args.source_format,
            since=args.since,
        )
        print(json.dumps([s.to_dict() for s in summaries], indent=2, ensure_ascii=False))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
