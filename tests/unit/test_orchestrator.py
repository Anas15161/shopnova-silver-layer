"""Tests unitaires pour l'orchestrateur de pipeline Silver (Phase 7)."""

from src.orchestrator.models import PipelineRunSummary, RunStatus
from src.transformers.factory import TransformerFactory
from src.transformers.order_items_transformer import OrderItemsTransformer


def test_pipeline_run_summary_defaults():
    summary = PipelineRunSummary(
        run_id="orders-abc12345",
        dataset="orders",
        source_path="data/bronze_import/data/orders",
        source_format="json",
        storage_mode="parquet",
    )
    assert summary.status == RunStatus.SUCCESS
    assert summary.raw_records == 0
    assert summary.quality_pass_rate == 100.0
    as_dict = summary.to_dict()
    assert as_dict["dataset"] == "orders"
    assert as_dict["status"] == "SUCCESS"


def test_transformer_factory_supports_order_items():
    transformer = TransformerFactory.get_transformer("order_items")
    assert isinstance(transformer, OrderItemsTransformer)
