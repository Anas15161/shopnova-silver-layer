"""End-to-end Silver Layer pipeline orchestrator."""

import json
import logging
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Union

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.adapters.factory import SourceAdapterFactory
from src.orchestrator.models import PipelineRunSummary, RunStatus
from src.quality.engine import DataQualityEngine
from src.quality.quarantine import QuarantineManager
from src.schemas.manager import SchemaManager
from src.storage.iceberg_writer import IcebergWriter
from src.storage.table_manager import IcebergTableManager
from src.transformers.factory import TransformerFactory

logger = logging.getLogger("shopnova.silver.orchestrator")


class SilverPipelineOrchestrator:
    """Chains Reader -> Schema -> Transform -> Data Quality -> Quarantine -> Storage."""

    DEFAULT_DATASETS: List[str] = ["customers", "products", "orders", "order_items"]

    def __init__(
        self,
        spark: SparkSession,
        schemas_dir: Optional[Union[str, Path]] = None,
        quality_rules_dir: Optional[Union[str, Path]] = None,
        storage_mode: str = "iceberg",
        output_dir: Optional[Union[str, Path]] = None,
        quarantine_target: Optional[str] = None,
        catalog: Optional[str] = None,
        namespace: Optional[str] = None,
        soft_delete: bool = True,
    ):
        self.spark = spark
        self.storage_mode = storage_mode.lower()
        self.soft_delete = soft_delete
        self.output_dir = Path(output_dir) if output_dir else Path("data/silver_output")

        self.schema_manager = SchemaManager(schemas_dir=schemas_dir)
        q_target = quarantine_target
        if q_target is None and self.storage_mode == "parquet":
            q_target = str(self.output_dir / "quarantine")
        self.quality_engine = DataQualityEngine(
            rules_dir=quality_rules_dir,
            quarantine_manager=QuarantineManager(quarantine_target=q_target),
        )
        self.table_manager = IcebergTableManager(spark, catalog=catalog, namespace=namespace)
        self.iceberg_writer = IcebergWriter(spark, catalog=catalog, namespace=namespace)

    def _save_quality_report(self, summary: PipelineRunSummary) -> None:
        """Persists JSON quality & run summary report under output_dir/reports/."""
        if self.storage_mode == "parquet":
            reports_dir = self.output_dir / "reports"
            reports_dir.mkdir(parents=True, exist_ok=True)
            latest_path = reports_dir / f"{summary.dataset}_latest.json"
            with open(latest_path, "w", encoding="utf-8") as f:
                json.dump(summary.to_dict(), f, indent=2, ensure_ascii=False)

    def run_dataset(
        self,
        dataset: str,
        source_path: str,
        source_format: Optional[str] = None,
        since: Optional[str] = None,
        read_options: Optional[Dict] = None,
        auto_quarantine: bool = True,
    ) -> PipelineRunSummary:
        """Executes the full Silver pipeline for a single dataset."""
        run_id = f"{dataset}-{uuid.uuid4().hex[:8]}"
        t0 = time.monotonic()
        detected_format = source_format or SourceAdapterFactory.detect_format(source_path)

        summary = PipelineRunSummary(
            run_id=run_id,
            dataset=dataset,
            source_path=source_path,
            source_format=detected_format,
            storage_mode=self.storage_mode,
        )

        logger.info(
            "Starting Silver pipeline run_id=%s dataset=%s format=%s path=%s mode=%s",
            run_id,
            dataset,
            detected_format,
            source_path,
            self.storage_mode,
        )

        try:
            # 1. Read Bronze via Source Adapter
            adapter = SourceAdapterFactory.get_adapter(detected_format, self.spark)
            opts = dict(read_options or {})
            if detected_format == "json" and "basePath" not in opts:
                if source_path.rstrip("/").endswith(dataset) or source_path.startswith("s3"):
                    opts["basePath"] = source_path
            raw_df = adapter.read(source_path, options=opts)
            if since and "ingestion_date" in raw_df.columns:
                raw_df = raw_df.where(F.col("ingestion_date") >= F.lit(since))

            summary.raw_records = raw_df.count()
            if summary.raw_records == 0:
                summary.status = RunStatus.SKIPPED
                summary.finished_at = datetime.now(timezone.utc).isoformat()
                summary.duration_seconds = round(time.monotonic() - t0, 2)
                logger.info("No records found for dataset=%s; skipping.", dataset)
                return summary

            # 2. Schema validation & canonical mapping
            schema_cfg = self.schema_manager.load_schema(dataset)
            canonical_df = self.schema_manager.validate_and_transform(raw_df, schema_cfg)

            # 3. Business transformations & CDC LSN deduplication
            transformer = TransformerFactory.get_transformer(dataset)
            transformed_df = transformer.transform(canonical_df)
            summary.transformed_records = transformed_df.count()

            # 4. Data Quality evaluation & Quarantine routing
            quality_cfg = self.quality_engine.load_config(dataset)
            valid_df, _quarantined_df, quality_report = self.quality_engine.evaluate(
                transformed_df, quality_cfg, auto_quarantine=auto_quarantine
            )
            summary.valid_records = quality_report.valid_records
            summary.quarantined_records = quality_report.quarantined_records
            summary.quality_pass_rate = quality_report.pass_rate
            summary.quality_report = quality_report

            # 5. Persist Silver table
            if self.storage_mode == "iceberg":
                self.table_manager.ensure_namespace()
                create_fn = getattr(self.table_manager, f"create_{dataset}_table", None)
                if create_fn:
                    create_fn()
                summary.merged_records = self.iceberg_writer.merge(
                    valid_df, dataset, soft_delete=self.soft_delete
                )
                summary.output_location = f"{self.table_manager.full_namespace}.{dataset}"
            elif self.storage_mode == "parquet":
                dest = self.output_dir / "silver" / dataset
                dest.parent.mkdir(parents=True, exist_ok=True)
                valid_df.write.mode("overwrite").parquet(str(dest))
                summary.merged_records = summary.valid_records
                summary.output_location = str(dest)
            else:
                raise ValueError(
                    f"Unsupported storage_mode '{self.storage_mode}'. Use 'iceberg' or 'parquet'."
                )

            summary.status = RunStatus.SUCCESS
            logger.info(
                "Completed run_id=%s dataset=%s raw=%d transformed=%d valid=%d "
                "quarantined=%d pass_rate=%.2f%% output=%s",
                run_id,
                dataset,
                summary.raw_records,
                summary.transformed_records,
                summary.valid_records,
                summary.quarantined_records,
                summary.quality_pass_rate,
                summary.output_location,
            )
        except Exception as exc:
            summary.status = RunStatus.FAILED
            summary.error = str(exc)
            logger.exception("Pipeline failed for run_id=%s dataset=%s: %s", run_id, dataset, exc)
            raise
        finally:
            summary.finished_at = datetime.now(timezone.utc).isoformat()
            summary.duration_seconds = round(time.monotonic() - t0, 2)
            self._save_quality_report(summary)

        return summary

    def run_all(
        self,
        bronze_root: str,
        datasets: Optional[List[str]] = None,
        source_format: str = "json",
        since: Optional[str] = None,
        auto_quarantine: bool = True,
    ) -> List[PipelineRunSummary]:
        """Runs the pipeline sequentially for all specified datasets under bronze_root."""
        targets = datasets or self.DEFAULT_DATASETS
        results: List[PipelineRunSummary] = []
        root = bronze_root.rstrip("/")
        for ds in targets:
            path = f"{root}/{ds}"
            results.append(
                self.run_dataset(
                    dataset=ds,
                    source_path=path,
                    source_format=source_format,
                    since=since,
                    auto_quarantine=auto_quarantine,
                )
            )
        return results
