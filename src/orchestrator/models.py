"""Pydantic models for Silver pipeline execution tracking and auditability."""

from datetime import datetime, timezone
from enum import Enum
from typing import Dict, Optional
from pydantic import BaseModel, Field
from src.quality.models import QualityReport


class RunStatus(str, Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class PipelineRunSummary(BaseModel):
    """Structured execution report produced by a single Silver pipeline run."""

    run_id: str
    dataset: str
    source_path: str
    source_format: str
    storage_mode: str = "iceberg"
    status: RunStatus = RunStatus.SUCCESS
    raw_records: int = 0
    transformed_records: int = 0
    valid_records: int = 0
    quarantined_records: int = 0
    merged_records: int = 0
    quality_pass_rate: float = 100.0
    duration_seconds: float = 0.0
    output_location: Optional[str] = None
    error: Optional[str] = None
    started_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    finished_at: Optional[str] = None
    quality_report: Optional[QualityReport] = None

    def to_dict(self) -> Dict:
        return self.model_dump()
