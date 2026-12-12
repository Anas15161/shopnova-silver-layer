# ShopNova — Guide de Passation Silver ➔ Gold

> **Projet** : ShopNova E-Commerce Data Lakehouse (EMG Rabat)  
> **Couche livrée** : Silver Layer (PySpark + Apache Iceberg v2 + FastAPI)  
> **Auteur** : Anas HADDOU — Encadrant : Prof. M. KHALD  
> **Dépôt GitHub** : https://github.com/Anas15161/shopnova-silver-layer  
> **Données source validées** : `bronze_export.zip` (33 159 événements CDC, SHA-256 : `11488ed9197745ce1e813057b97962bfa1c55df12e8024b5aa17c4633fc9d8f6`)

---

## 1. Chiffres de Référence & Réconciliation ECO-06

| Table Silver | Lignes totales | Lignes **live** (`NOT is_deleted`) | Soft-deleted | Taux qualité | Clé primaire |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `customers` | 5 008 | **5 008** | 0 | **100 %** | `customer_id` |
| `products` | 250 | **250** | 0 | **100 %** | `product_id` |
| `orders` | 8 292 | **8 291** | 1 | **100 %** | `order_id` |
| `order_items` | 18 280 | **18 279** | 1 | **100 %** | `order_item_id` |

### Réconciliation ECO-06 (`orders` où `NOT is_deleted`)
* **Répartition par statut** : `cancelled = 1 524` · `paid = 124` · `pending = 148` · `refunded = 949` · `shipped = 5 546`
* **Revenu ECO-06 (`status IN ('paid', 'shipped')`)** :
  * **Nombre de commandes** : **`5 670`**
  * **Montant total** : **`3 338 185.18 EUR`**

> **Règle obligatoire pour Gold (dbt / DuckDB)** : toujours filtrer **`WHERE NOT is_deleted`** sur les 4 tables Silver. Les suppressions CDC (`op = 'd'`) sont gérées en *soft delete* afin de garantir l'idempotence lors des rejeux Bronze.

---

## 2. Les 3 Modes de Consommation pour la Couche Gold

### Option A — Parquet local (le plus rapide, sans Docker)
Les 4 tables propres sont déjà fournies dans `data/silver_output/silver/` :
```sql
-- Exemple DuckDB
SELECT COUNT(*), SUM(total_amount)
FROM read_parquet('data/silver_output/silver/orders/*.parquet')
WHERE NOT is_deleted AND status IN ('paid', 'shipped');
-- Attendu : 5670 | 3338185.18
```

### Option B — Apache Iceberg (avec la stack Docker Silver)
```bash
docker compose up -d
# Catalogue REST : http://127.0.0.1:8181
# Endpoint MinIO : http://127.0.0.1:9000 (path-style, identifiants dans .env.example)
# Tables : lake.silver.customers | lake.silver.products | lake.silver.orders | lake.silver.order_items
```
*(Note : le Spark Master UI est exposé sur `http://127.0.0.1:8085`.)*

### Option C — API REST FastAPI (sans Spark)
```bash
# Depuis les Parquet locaux :
make api

# Depuis Apache Iceberg (Docker actif) :
make api-iceberg
```
Documentation interactive Swagger : **http://127.0.0.1:8000/docs**

| Endpoint | Rôle |
| :--- | :--- |
| `GET /api/v1/silver/health` | État du service, backend actif et tables disponibles |
| `GET /api/v1/silver/orders` | Commandes paginées/filtrables (`status`, `customer_id`, `include_deleted`) |
| `GET /api/v1/silver/orders/{order_id}` | Détail d'une commande |
| `GET /api/v1/silver/order-items` | Lignes de commande (`order_id`, `product_id`, `include_deleted`) |
| `GET /api/v1/silver/customers` | Clients (`segment`, `country_code`, `include_deleted`) |
| `GET /api/v1/silver/products` | Produits (`category`, `is_active`, `include_deleted`) |
| `GET /api/v1/silver/reconciliation` | Chiffres ECO-06 calculés en direct sur `orders` |
| `GET /api/v1/silver/quality` | Rapports d'audit qualité (les 4 tables) |

---

## 3. Colonnes Techniques Communes (Traçabilité CDC)

Toutes les tables incluent :
* `is_deleted` (`BOOLEAN`) : `true` si le dernier événement CDC est un `DELETE` (`op = 'd'`)
* `_last_op` (`STRING`) : dernière opération (`r`, `c`, `u`, `d`)
* `_source_lsn` (`BIGINT`) : position WAL PostgreSQL utilisée pour l'ordonnancement et l'anti-régression
* `_event_id` (`STRING`) : identifiant unique Bronze (déduplication *at-least-once*)
* `_source_ts` (`TIMESTAMP`) : horodatage de commit PostgreSQL (UTC)
* `_ingested_at` (`TIMESTAMP`) : horodatage d'arrivée dans Bronze (UTC)

---

## 4. Remarque sur la colonne prix des produits
* Dans `silver.products`, le prix unitaire est nommé **`price`** (`DECIMAL(10,2)`, mappé depuis `unit_price` du Bronze).
* Dans `silver.order_items`, le prix figé à la commande est nommé **`unit_price`** (`DECIMAL(10,2)`) et le total de ligne **`line_total`** (`DECIMAL(12,2)`).

---

## 5. Ré-exécuter le Pipeline Silver (optionnel)

```bash
# Mode local (Parquet dans data/silver_output/)
make run-bronze-local

# Mode Docker (Apache Iceberg dans lake.silver.*)
make run-bronze-iceberg

# Vérifier les tests unitaires
make test
```
