"""Tests unitaires pour l'API REST FastAPI Silver (Phase 8)."""

from pathlib import Path
from unittest.mock import MagicMock

import pyarrow as pa

from src.api.config import APISettings
from src.api.main import health, list_orders, reconciliation
from src.api.repository import SilverRepository


def _make_mock_repo() -> SilverRepository:
    settings = APISettings(backend="parquet", parquet_dir=Path("/nonexistent"))
    repo = SilverRepository(settings=settings)
    orders_table = pa.table(
        {
            "order_id": [1, 2, 3, 4],
            "customer_id": [10, 11, 12, 13],
            "status": ["paid", "shipped", "cancelled", "paid"],
            "total_amount": ["100.50", "200.25", "50.00", "999.00"],
            "is_deleted": [False, False, False, True],
        }
    )
    repo._load_table = MagicMock(return_value=orders_table)
    repo.available_tables = MagicMock(return_value=["customers", "orders"])
    return repo


def test_api_health_endpoint():
    repo = _make_mock_repo()
    resp = health(repo=repo)
    assert resp["status"] == "healthy"
    assert "orders" in resp["available_tables"]


def test_api_list_orders_excludes_deleted_and_filters():
    repo = _make_mock_repo()
    res_all = list_orders(
        status=None, customer_id=None, include_deleted=False, limit=50, offset=0, repo=repo
    )
    assert res_all["total"] == 3
    assert res_all["count"] == 3

    res_paid = list_orders(
        status="paid", customer_id=None, include_deleted=False, limit=50, offset=0, repo=repo
    )
    assert res_paid["total"] == 1
    assert res_paid["data"][0]["order_id"] == 1

    res_with_deleted = list_orders(
        status=None, customer_id=None, include_deleted=True, limit=50, offset=0, repo=repo
    )
    assert res_with_deleted["total"] == 4


def test_api_reconciliation_eco06():
    repo = _make_mock_repo()
    rec = reconciliation(repo=repo)
    assert rec["live_orders"] == 3
    assert rec["deleted_orders"] == 1
    assert rec["revenue_orders"] == 2
    assert rec["revenue_total"] == "300.75"
    assert rec["orders_by_status"] == {"cancelled": 1, "paid": 1, "shipped": 1}
