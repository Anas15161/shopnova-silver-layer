# Exécution de la PHASE 8 — Service REST FastAPI (Silver Layer API)

API REST légère exposant les tables Silver propres et les métriques de qualité / réconciliation ECO-06 à l'équipe Gold et aux consommateurs, **sans relancer Spark** à chaque requête (lecture directe via PyArrow Parquet / PyIceberg).

---

## 1. Endpoints implémentés (`src/api/main.py`)

| Méthode | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/api/v1/silver/health` | État du service, backend actif et tables disponibles |
| `GET` | `/api/v1/silver/orders` | Liste paginée/filtrée des commandes (`status`, `customer_id`, `include_deleted`) |
| `GET` | `/api/v1/silver/orders/{order_id}` | Détail d'une commande par PK |
| `GET` | `/api/v1/silver/order-items` | Liste paginée/filtrée (`order_id`, `product_id`, `include_deleted`) |
| `GET` | `/api/v1/silver/customers` | Liste paginée/filtrée (`segment`, `country_code`, `include_deleted`) |
| `GET` | `/api/v1/silver/products` | Liste paginée/filtrée (`category`, `is_active`, `include_deleted`) |
| `GET` | `/api/v1/silver/reconciliation` | Calcul temps réel ECO-06 (`revenue_orders`, `revenue_total`, `orders_by_status`) |
| `GET` | `/api/v1/silver/quality` | Rapports d'audit qualité et résumés d'exécution des pipelines |

Documentation interactive Swagger disponible sur : `http://127.0.0.1:8000/docs`.

## 2. Lancement

```bash
make api
# ou directement :
.venv/bin/uvicorn src.api.main:app --host 0.0.0.0 --port 8000 --reload
```

Par défaut, l'API lit `data/silver_output` (Parquet). Pour basculer sur Iceberg REST (Docker actif), définir :
```bash
export SILVER_API_BACKEND=iceberg
```
