# Exécution de la PHASE 7 — Pipeline Orchestration & Alignement Bronze

Ce document consigne l'alignement de la couche Silver sur le livrable réel Bronze (`bronze_export.zip`, 33 159 événements CDC Debezium) ainsi que l'implémentation de l'orchestrateur unifié (`src/orchestrator/`).

---

## 1. Alignement avec le contrat Bronze réel (`IMPORT_BRONZE_ETAPES.md`)

- **SHA-256 vérifié** : `11488ed9197745ce1e813057b97962bfa1c55df12e8024b5aa17c4633fc9d8f6` (608 fichiers JSONL).
- **Enveloppe Debezium** : support de `payload.after.*` et `payload.before.*` (sélection automatique de `before` sur `op = 'd'` dans `src/schemas/manager.py`).
- **Colonnes ajoutées/alignées** :
  - `orders.yaml` : `currency`, `status_change_count`.
  - `customers.yaml` : `country_code`, `segment`, `updated_at`.
  - `products.yaml` : alias `unit_price` → `price`, `sku`, `is_active`, `updated_at`.
  - `order_items.yaml` + `order_items_quality.yaml` + `OrderItemsTransformer` : 4ème table ajoutée (PK `order_item_id`).
- **Déduplication CDC** : `dropDuplicates(["_event_id"])` puis tri `(_source_lsn DESC, _kafka_offset DESC, _ingested_at DESC)`.
- **Soft Delete Iceberg** : `IcebergWriter.merge(..., soft_delete=True)` par défaut afin d'empêcher la résurrection de lignes supprimées lors d'un rejeu Bronze.

---

## 2. Résultats d'exécution E2E (33 159 événements réels)

Commande exécutée :
```bash
python3 -m src.orchestrator.cli --bronze-root data/bronze_import/data --format json --storage-mode parquet --output-dir data/silver_output
```

| Table | Événements Bronze lus | Lignes Silver (`transformed`) | Quarantaine | Taux qualité | Live (hors soft delete) | Deleted |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `customers` | 5 008 | 5 008 | 0 | 100.0 % | **5 008** | 0 |
| `products` | 1 148 | 250 | 0 | 100.0 % | **250** | 0 |
| `orders` | 8 722 | 8 292 | 0 | 100.0 % | **8 291** | 1 |
| `order_items` | 18 281 | 18 280 | 0 | 100.0 % | **18 279** | 1 |
| **TOTAL** | **33 159** | **31 830** | **0** | **100.0 %** | **31 828** | **2** |

## 3. Réconciliation ECO-06 (vs `bronze_check.json`)

- **Commandes par statut (live)** : `cancelled=1524`, `paid=124`, `pending=148`, `refunded=949`, `shipped=5546` (**EXACT MATCH**).
- **Revenu ECO-06 (`paid` + `shipped`)** : **5 670 commandes**, **3 338 185.18 EUR** (**EXACT MATCH** au centime près).
