# Exécution de la PHASE 9 — Testing & Integration (Docker + Iceberg + FastAPI)

Ce document consigne la validation d'intégration complète de bout en bout sur l'infrastructure Docker réelle (**MinIO + Iceberg REST Catalog + Apache Spark 3.5 + FastAPI**) à partir des **33 159 événements CDC Bronze** exportés par l'équipe Source + Ingestion.

---

## 1. Infrastructure Docker vérifiée

- `shopnova-minio` : **healthy** (ports `9000`/`9001`).
- `shopnova-iceberg-rest` : **healthy** (port `8181`).
- `shopnova-spark-iceberg` : **running** (ports `8888`, `8085:8080`, `4040`).
  - *Correction* : port hôte Spark Master UI remappé sur `8085:8080` pour éviter un conflit local sur le port `8080`.
- Tests d'intégration hôte (`pytest tests/integration/`) : **3 / 3 passés**.

## 2. Pipeline E2E Bronze ➔ Silver ➔ Apache Iceberg

```bash
make run-bronze-iceberg
```

| Table Iceberg | Total | Live | Soft-deleted | Snapshots | Dernier Snapshot ID | Qualité |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `lake.silver.customers` | 5 008 | **5 008** | 0 | 1 | `5707842331525408906` | 100.0 % |
| `lake.silver.products` | 250 | **250** | 0 | 1 | `5143267912215221540` | 100.0 % |
| `lake.silver.orders` | 8 292 | **8 291** | 1 | 1 | `2792000945757586543` | 100.0 % |
| `lake.silver.order_items` | 18 280 | **18 279** | 1 | 1 | `7615088395569276281` | 100.0 % |

## 3. Réconciliation ECO-06 & Time Travel Iceberg

- **Spark SQL sur `lake.silver.orders`** :
  - `revenue_orders` = **5 670**
  - `revenue_total` = **3 338 185.18 EUR**
  - **Concordance exacte** avec `bronze_check.json` et `IMPORT_BRONZE_ETAPES.md`.
- **Time Travel** : lecture au snapshot `2792000945757586543` ➔ `live_count = 8291` (validé).

## 4. Validation FastAPI directement sur Apache Iceberg (`SILVER_API_BACKEND=iceberg`)

- `GET /api/v1/silver/health` : `status: "healthy"`, `backend: "iceberg"`, 4 tables exposées.
- `GET /api/v1/silver/reconciliation` : `live_orders: 8291`, `deleted_orders: 1`, `revenue_orders: 5670`, `revenue_total: "3338185.18"`, `orders_by_status`: `{cancelled: 1524, paid: 124, pending: 148, refunded: 949, shipped: 5546}`.
- `GET /api/v1/silver/customers` : `total = 5008`.
- `GET /api/v1/silver/products` : `total = 250`.
- `GET /api/v1/silver/order-items` : `total = 18279`.

Lancement :
```bash
make api-iceberg   # Swagger : http://127.0.0.1:8000/docs
```
