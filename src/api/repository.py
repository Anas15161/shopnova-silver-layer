"""Fast, Spark-free read repository over Silver Parquet or Iceberg tables."""

import json
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from src.api.config import APISettings


def _serialize_value(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return value


def _serialize_rows(table: pa.Table) -> List[Dict[str, Any]]:
    rows = table.to_pylist()
    return [{k: _serialize_value(v) for k, v in row.items()} for row in rows]


class SilverRepository:
    """Reads Silver tables via PyArrow (Parquet) or PyIceberg without launching Spark."""

    TABLES: Tuple[str, ...] = ("customers", "products", "orders", "order_items")

    def __init__(self, settings: Optional[APISettings] = None):
        self.settings = settings or APISettings()
        self._iceberg_catalog = None

    def _get_iceberg_catalog(self):
        if self._iceberg_catalog is None:
            from pyiceberg.catalog import load_catalog

            self._iceberg_catalog = load_catalog(
                self.settings.iceberg_catalog,
                **{
                    "uri": self.settings.iceberg_rest_uri,
                    "s3.endpoint": self.settings.s3_endpoint,
                    "s3.access-key-id": self.settings.s3_access_key,
                    "s3.secret-access-key": self.settings.s3_secret_key,
                    "s3.region": self.settings.s3_region,
                },
            )
        return self._iceberg_catalog

    def _load_table(self, table_name: str) -> pa.Table:
        if self.settings.backend == "iceberg":
            cat = self._get_iceberg_catalog()
            tbl = cat.load_table(f"{self.settings.iceberg_namespace}.{table_name}")
            return tbl.scan().to_arrow()

        table_path = self.settings.parquet_dir / "silver" / table_name
        if not table_path.exists():
            raise FileNotFoundError(f"Silver table not found at {table_path}")
        if table_path.is_dir():
            return ds.dataset(str(table_path), format="parquet").to_table()
        return pq.read_table(str(table_path))

    def available_tables(self) -> List[str]:
        if self.settings.backend == "iceberg":
            try:
                cat = self._get_iceberg_catalog()
                ns = self.settings.iceberg_namespace
                return [ident[-1] for ident in cat.list_tables(ns)]
            except Exception:
                return []

        silver_dir = self.settings.parquet_dir / "silver"
        if not silver_dir.exists():
            return []
        return sorted(p.name for p in silver_dir.iterdir() if p.is_dir())

    def query(
        self,
        table_name: str,
        filters: Optional[Dict[str, Any]] = None,
        include_deleted: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Reads, filters, and paginates a Silver table."""
        table = self._load_table(table_name)
        rows = _serialize_rows(table)

        filtered = []
        for row in rows:
            if not include_deleted and row.get("is_deleted") is True:
                continue
            match = True
            if filters:
                for col, expected in filters.items():
                    if expected is None:
                        continue
                    actual = row.get(col)
                    if isinstance(expected, str) and isinstance(actual, str):
                        if actual.lower() != expected.lower():
                            match = False
                            break
                    elif actual != expected:
                        match = False
                        break
            if match:
                filtered.append(row)

        total = len(filtered)
        page = filtered[offset : offset + limit]
        return {
            "table": table_name,
            "total": total,
            "limit": limit,
            "offset": offset,
            "count": len(page),
            "data": page,
        }

    def get_by_pk(
        self, table_name: str, pk_col: str, pk_value: int, include_deleted: bool = False
    ) -> Optional[Dict[str, Any]]:
        result = self.query(
            table_name,
            filters={pk_col: pk_value},
            include_deleted=include_deleted,
            limit=1,
            offset=0,
        )
        return result["data"][0] if result["data"] else None

    def get_reconciliation(self) -> Dict[str, Any]:
        """Computes ECO-06 revenue reconciliation directly from Silver orders."""
        orders_table = self._load_table("orders")
        rows = orders_table.to_pylist()

        live_rows = [r for r in rows if not r.get("is_deleted")]
        deleted_count = len(rows) - len(live_rows)

        by_status: Dict[str, int] = {}
        revenue_orders = 0
        revenue_total = Decimal("0.00")

        for r in live_rows:
            status = (r.get("status") or "unknown").lower()
            by_status[status] = by_status.get(status, 0) + 1
            if status in ("paid", "shipped"):
                revenue_orders += 1
                amt = r.get("total_amount")
                if amt is not None:
                    revenue_total += Decimal(str(amt))

        return {
            "currency": "EUR",
            "formula": "SUM(total_amount) WHERE NOT is_deleted AND status IN ('paid', 'shipped')",
            "live_orders": len(live_rows),
            "deleted_orders": deleted_count,
            "orders_by_status": dict(sorted(by_status.items())),
            "revenue_orders": revenue_orders,
            "revenue_total": str(revenue_total.quantize(Decimal("0.01"))),
        }

    def get_quality_reports(self) -> List[Dict[str, Any]]:
        reports_dir = self.settings.parquet_dir / "reports"
        if not reports_dir.exists():
            return []
        reports = []
        for path in sorted(reports_dir.glob("*_latest.json")):
            with open(path, "r", encoding="utf-8") as f:
                reports.append(json.load(f))
        return reports
