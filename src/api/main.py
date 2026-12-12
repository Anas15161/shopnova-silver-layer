"""FastAPI REST service exposing ShopNova Silver Layer tables to Gold & consumers."""

from typing import Any, Dict, Optional

from fastapi import Depends, FastAPI, HTTPException, Query

from src.api.config import APISettings
from src.api.repository import SilverRepository

app = FastAPI(
    title="ShopNova Silver Layer API",
    description=(
        "API REST de la couche Silver (PySpark + Apache Iceberg / Parquet). "
        "Lit directement les tables Silver préparées sans relancer Spark."
    ),
    version="1.0.0",
)

_default_settings = APISettings()


def get_repository() -> SilverRepository:
    return SilverRepository(_default_settings)


def _handle_missing(exc: Exception) -> None:
    if isinstance(exc, FileNotFoundError):
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/v1/silver/health", tags=["Monitoring"])
def health(repo: SilverRepository = Depends(get_repository)) -> Dict[str, Any]:
    tables = repo.available_tables()
    return {
        "status": "healthy" if tables else "degraded",
        "backend": repo.settings.backend,
        "available_tables": tables,
    }


@app.get("/api/v1/silver/orders", tags=["Silver Tables"])
def list_orders(
    status: Optional[str] = Query(None, description="Filtrer par statut de commande"),
    customer_id: Optional[int] = Query(None, description="Filtrer par customer_id"),
    include_deleted: bool = Query(False, description="Inclure les lignes soft-deleted"),
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    repo: SilverRepository = Depends(get_repository),
) -> Dict[str, Any]:
    try:
        return repo.query(
            "orders",
            filters={"status": status, "customer_id": customer_id},
            include_deleted=include_deleted,
            limit=limit,
            offset=offset,
        )
    except Exception as exc:
        _handle_missing(exc)


@app.get("/api/v1/silver/orders/{order_id}", tags=["Silver Tables"])
def get_order(
    order_id: int,
    include_deleted: bool = Query(False),
    repo: SilverRepository = Depends(get_repository),
) -> Dict[str, Any]:
    try:
        row = repo.get_by_pk("orders", "order_id", order_id, include_deleted=include_deleted)
    except Exception as exc:
        _handle_missing(exc)
    if row is None:
        raise HTTPException(status_code=404, detail=f"Order {order_id} not found")
    return row


@app.get("/api/v1/silver/order-items", tags=["Silver Tables"])
def list_order_items(
    order_id: Optional[int] = Query(None, description="Filtrer par order_id"),
    product_id: Optional[int] = Query(None, description="Filtrer par product_id"),
    include_deleted: bool = Query(False),
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    repo: SilverRepository = Depends(get_repository),
) -> Dict[str, Any]:
    try:
        return repo.query(
            "order_items",
            filters={"order_id": order_id, "product_id": product_id},
            include_deleted=include_deleted,
            limit=limit,
            offset=offset,
        )
    except Exception as exc:
        _handle_missing(exc)


@app.get("/api/v1/silver/customers", tags=["Silver Tables"])
def list_customers(
    segment: Optional[str] = Query(None, description="regular, premium, vip"),
    country_code: Optional[str] = Query(None, description="Code pays ISO-2 (FR, ES, ...)"),
    include_deleted: bool = Query(False),
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    repo: SilverRepository = Depends(get_repository),
) -> Dict[str, Any]:
    try:
        return repo.query(
            "customers",
            filters={"segment": segment, "country_code": country_code},
            include_deleted=include_deleted,
            limit=limit,
            offset=offset,
        )
    except Exception as exc:
        _handle_missing(exc)


@app.get("/api/v1/silver/products", tags=["Silver Tables"])
def list_products(
    category: Optional[str] = Query(None, description="Filtrer par catégorie"),
    is_active: Optional[bool] = Query(None, description="Filtrer par statut actif"),
    include_deleted: bool = Query(False),
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    repo: SilverRepository = Depends(get_repository),
) -> Dict[str, Any]:
    try:
        return repo.query(
            "products",
            filters={"category": category, "is_active": is_active},
            include_deleted=include_deleted,
            limit=limit,
            offset=offset,
        )
    except Exception as exc:
        _handle_missing(exc)


@app.get("/api/v1/silver/reconciliation", tags=["Gold Handoff"])
def reconciliation(repo: SilverRepository = Depends(get_repository)) -> Dict[str, Any]:
    """ECO-06 revenue reconciliation calculated from live Silver orders."""
    try:
        return repo.get_reconciliation()
    except Exception as exc:
        _handle_missing(exc)


@app.get("/api/v1/silver/quality", tags=["Monitoring"])
def quality_reports(repo: SilverRepository = Depends(get_repository)) -> Dict[str, Any]:
    reports = repo.get_quality_reports()
    return {"count": len(reports), "reports": reports}
