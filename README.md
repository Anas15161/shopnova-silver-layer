<div align="center">

<img src="image-removebg-preview.png" alt="ShopNova Logo" width="130"/>

# 🛍️ ShopNova — Data Lakehouse Silver Layer

**Pipeline CDC modulaire, résilient et idempotent (PySpark · Apache Iceberg v2 · MinIO · FastAPI)**

[![Progress](https://img.shields.io/badge/Progression-100%25%20(11%2F11%20Phases)-16a34a?style=for-the-badge)](PHASE_9_EXECUTION.md)
[![Tests](https://img.shields.io/badge/Tests-36%2F36%20Passed-16a34a?style=for-the-badge&logo=pytest&logoColor=white)](tests/)
[![Quality](https://img.shields.io/badge/Data%20Quality-100%25%20Pass%20Rate-0284c7?style=for-the-badge)](docs/PHASE_5_DATA_QUALITY.md)
[![ECO-06](https://img.shields.io/badge/ECO--06-3%2C338%2C185.18%20EUR%20✓-7c3aed?style=for-the-badge)](GOLD_HANDOFF.md)

[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?style=flat-square&logo=python&logoColor=white)](pyproject.toml)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?style=flat-square&logo=apachespark&logoColor=white)](docker-compose.yml)
[![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-v2%20MOR-0ea5e9?style=flat-square)](docs/PHASE_6_ICEBERG_STORAGE.md)
[![MinIO](https://img.shields.io/badge/MinIO-S3%20Compatible-C72C48?style=flat-square&logo=minio&logoColor=white)](docker-compose.yml)
[![FastAPI](https://img.shields.io/badge/FastAPI-REST%20API-009688?style=flat-square&logo=fastapi&logoColor=white)](src/api/main.py)
[![Docker](https://img.shields.io/badge/Docker-Compose%20v2-2496ED?style=flat-square&logo=docker&logoColor=white)](docker-compose.yml)
[![Code Style](https://img.shields.io/badge/Code%20Style-Black%20%7C%20Flake8-000000?style=flat-square)](Makefile)

*Projet académique — **École Marocaine d'Ingénierie (EMG Rabat)** · 3ᵉ année Génie Informatique*  
*Auteur : **Anas HADDOU** · Encadrant : **Prof. M. KHALD** · Année 2026–2027*

[Architecture](#-architecture-du-lakehouse) • [Résultats Vérifiés](#-résultats-vérifiés--réconciliation-eco-06) • [Phases 0–10](#-feuille-de-route-des-11-phases) • [Démarrage Rapide](#-démarrage-rapide) • [API FastAPI](#-api-rest-fastapi) • [Passation Gold](GOLD_HANDOFF.md)

</div>

---

## 🎯 Aperçu du Projet

**ShopNova Silver Layer** implémente le cœur de traitement, de qualité et de persistance ACID du Data Lakehouse e-commerce ShopNova. Le système consomme des événements **CDC Debezium** bruts depuis la couche Bronze (`customers`, `products`, `orders`, `order_items`), les valide, les déduplique strictement par **LSN PostgreSQL**, applique les contrôles qualité sur **5 dimensions** (avec mise en quarantaine automatique), stocke les tables canoniques dans **Apache Iceberg Format v2 (Merge-On-Read)** sur **MinIO S3**, et les expose via une **API REST FastAPI** sans relancer Spark.

### ✨ Points Clés
* **Découplage total Bronze ➔ Silver** : adaptateurs multi-formats (CSV, JSON CDC, Parquet, Iceberg) et contrats déclaratifs YAML ([BRONZE_ADAPTABILITY_GUIDE.md](BRONZE_ADAPTABILITY_GUIDE.md)).
* **Exactitude CDC garantie** : gestion de `r` (snapshot), `c` (insert), `u` (update), `d` (**soft delete** anti-résurrection), déduplication `_event_id` + tri `(_source_lsn DESC, _kafka_offset DESC)`.
* **Data Quality & Quarantaine** : 5 dimensions (Complétude, Unicité, Validité, Cohérence, Précision) + isolement des rejets dans `lake.quarantine`.
* **Apache Iceberg v2 (MOR)** : transactions `MERGE INTO` idempotentes, **Time Travel** (`VERSION AS OF` / `TIMESTAMP AS OF`) et compaction (`rewrite_data_files`).
* **Exposition haute performance** : **FastAPI** lit directement Parquet (PyArrow) ou Iceberg REST (PyIceberg) — **0 démarrage Spark par requête**.

---

## 🏗️ Architecture du Lakehouse

<p align="center">
  <img src="Architecture_Data_Lakehouse_Silver.png" alt="Architecture Data Lakehouse Silver" width="100%"/>
</p>

### Flux Medallion End-to-End

```mermaid
flowchart LR
    subgraph SRC["Source & Ingestion (Binôme)"]
        PG[("PostgreSQL 17\nWAL / pgoutput")] --> DBZ["Debezium 3.7\n+ Kafka 4.3 KRaft"]
        DBZ --> CON["consumer.py\nat-least-once"]
        CON --> BRZ[("MinIO S3\nBucket bronze\n(JSONL CDC)")]
    end

    subgraph SIL["Couche Silver (Ce dépôt)"]
        direction LR
        ADP["1. Source Adapters\n(CSV/JSON/Parquet/Iceberg)"] --> SCH["2. Schema Manager\nYAML · payload.after/before"]
        SCH --> TRF["3. Transformers\nDedup event_id + LSN"]
        TRF --> DQ["4. Data Quality\n5 dimensions · YAML"]
        DQ -- "Valides (100%)" --> ICE[("5. Apache Iceberg v2\nlake.silver.*\n(MOR + Snapshots)")]
        DQ -. "Erreurs" .-> QRN[("Quarantine\nlake.quarantine.*")]
        ICE --> API["6. FastAPI REST\nPyArrow / PyIceberg"]
    end

    subgraph GOLD["Gold & Consommation"]
        DBT["dbt + DuckDB\nSchéma en étoile"]
        BI["Grafana / Metabase\nKPIs ECO-07 & SLA"]
    end

    BRZ --> ADP
    ICE --> DBT --> BI
    API --> BI
```

---

## 📊 Résultats Vérifiés & Réconciliation ECO-06

Pipeline validé de bout en bout sur les **33 159 événements CDC réels** (`bronze_export.zip`, 608 fichiers JSONL, SHA-256 : `11488ed9197745ce1e813057b97962bfa1c55df12e8024b5aa17c4633fc9d8f6`) :

| Table Silver (`lake.silver.*`) | Événements Bronze | Total Silver | Lignes **live** (`NOT is_deleted`) | Soft-deleted | Quarantaine | Qualité | Snapshot Iceberg |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`customers`** | 5 008 | 5 008 | **5 008** | 0 | 0 | **100 %** | `5707842331525408906` |
| **`products`** | 1 148 | 250 | **250** | 0 | 0 | **100 %** | `5143267912215221540` |
| **`orders`** | 8 722 | 8 292 | **8 291** | 1 | 0 | **100 %** | `2792000945757586543` |
| **`order_items`** | 18 281 | 18 280 | **18 279** | 1 | 0 | **100 %** | `7615088395569276281` |
| **TOTAL** | **33 159** | **31 830** | **31 828** | **2** | **0** | **100 %** | — |

### 💰 Réconciliation ECO-06 (`orders` live)

> **Formule** : `SUM(total_amount) WHERE NOT is_deleted AND status IN ('paid', 'shipped')`

| Statut | Commandes | | Indicateur ECO-06 | Source Bronze | Silver Iceberg | FastAPI |
| :--- | :---: | :---: | :--- | :---: | :---: | :---: |
| `shipped` | 5 546 | | **Commandes revenu** | `5 670` | **`5 670`** | **`5 670`** ✅ |
| `paid` | 124 | | **Chiffre d'affaires** | `3 338 185.18 €` | **`3 338 185.18 €`** | **`3 338 185.18 €`** ✅ |
| `pending` | 148 | | **Tests automatisés** | — | **36 / 36 passés** | **100 %** ✅ |
| `cancelled` | 1 524 | | | | | |
| `refunded` | 949 | | | | | |

---

## 🗺️ Feuille de Route des 11 Phases

| Phase | Intitulé | Statut | Livrables principaux | Journal |
| :---: | :--- | :---: | :--- | :---: |
| **0** | **Project Foundation** | ✅ Complété | Structure Lakehouse, `Makefile`, `pyproject.toml`, baseline tests | [PHASE_0](PHASE_0_EXECUTION.md) |
| **1** | **Docker Infrastructure** | ✅ Complété | MinIO S3 (4 buckets), Iceberg REST (`8181`), Spark 3.5 (`8085:8080`) | [PHASE_1](PHASE_1_EXECUTION.md) |
| **2** | **Source Adapters** | ✅ Complété | `CSV`, `JSON` (CDC), `Parquet`, `Iceberg` + `SourceAdapterFactory` | [PHASE_2](PHASE_2_EXECUTION.md) |
| **3** | **Schema Management** | ✅ Complété | Contrats YAML (4 tables), mapping `payload.after/before`, cast strict | [PHASE_3](PHASE_3_EXECUTION.md) |
| **4** | **Transformation Engine** | ✅ Complété | Déduplication `_event_id` + LSN/`kafka_offset`, 4 transformers | [PHASE_4](PHASE_4_EXECUTION.md) |
| **5** | **Data Quality Framework** | ✅ Complété | Règles YAML (5 dimensions), `QualityReport`, `QuarantineManager` | [PHASE_5](PHASE_5_EXECUTION.md) |
| **6** | **Apache Iceberg Storage** | ✅ Complété | Tables v2 MOR, `MERGE` avec soft delete + garde LSN, Time Travel | [PHASE_6](PHASE_6_EXECUTION.md) |
| **7** | **Pipeline Orchestration** | ✅ Complété | `SilverPipelineOrchestrator`, CLI (`--storage-mode iceberg\|parquet`) | [PHASE_7](PHASE_7_EXECUTION.md) |
| **8** | **FastAPI REST Service** | ✅ Complété | 8 endpoints REST paginés/filtrés + `/reconciliation` + Swagger | [PHASE_8](PHASE_8_EXECUTION.md) |
| **9** | **Testing & Integration** | ✅ Complété | Validation Docker complète sur les 33 159 événements + ECO-06 | [PHASE_9](PHASE_9_EXECUTION.md) |
| **10** | **Documentation & Delivery** | ✅ Complété | `GOLD_HANDOFF.md`, ZIP Gold propre, Tableau PDF final | [GOLD_HANDOFF](GOLD_HANDOFF.md) |

---

## 🧱 Les 5 Piliers d'Adaptabilité Bronze ➔ Silver

La couche Silver reste **100 % découplée** du format et du nommage Bronze (détails complets dans [BRONZE_ADAPTABILITY_GUIDE.md](BRONZE_ADAPTABILITY_GUIDE.md)) :

1. **Adaptateurs de formats** : auto-détection CSV, JSON CDC, Parquet, Iceberg via `SourceAdapterFactory`.
2. **Contrats YAML déclaratifs** : mapping par alias ordonnés (ex. `["payload.after.unit_price", "payload.before.unit_price", "unit_price", "price"]`).
3. **Gestion native des `DELETE` CDC** : lecture dynamique de `payload.before` quand `op = 'd'`.
4. **Idempotence & anti-régression LSN** : `dropDuplicates(["_event_id"])` + soft delete + garde `source._source_lsn > target._source_lsn`.
5. **Résilience qualité** : les lignes invalides sont déroutées vers `lake.quarantine` sans interrompre le job.

---

## 🚀 Démarrage Rapide

### Prérequis
* Ubuntu 22.04 / 24.04 LTS (ou Linux/WSL2)
* Python 3.10+ · Docker Engine 24+ & Docker Compose v2+

### 1. Installation & tests
```bash
git clone https://github.com/Anas15161/shopnova-silver-layer.git
cd shopnova-silver-layer

make setup    # Crée .venv et installe les dépendances
make lint     # Vérifie Black & Flake8
make test     # Lance les 36 tests (unitaires + intégration)
```

### 2. Exécuter le pipeline Bronze ➔ Silver
```bash
# Mode Docker / Apache Iceberg (recommandé)
make docker-up           # MinIO (9000/9001), Iceberg REST (8181), Spark (8888, 8085)
make run-bronze-iceberg  # Écrit dans lake.silver.{customers,products,orders,order_items}

# Mode local / Parquet (sans Docker)
make run-bronze-local    # Écrit dans data/silver_output/silver/
```

### 3. Lancer l'API REST FastAPI
```bash
make api-iceberg   # Lit directement Iceberg REST (Docker actif)
# ou :
make api           # Lit directement data/silver_output/ (Parquet local)
```
Documentation interactive **Swagger UI** : **`http://127.0.0.1:8000/docs`**

---

## 🌐 API REST FastAPI

| Méthode | Endpoint | Description | Paramètres principaux |
| :---: | :--- | :--- | :--- |
| `GET` | `/api/v1/silver/health` | État du service, backend actif et tables exposées | — |
| `GET` | `/api/v1/silver/orders` | Liste paginée des commandes | `status`, `customer_id`, `include_deleted`, `limit`, `offset` |
| `GET` | `/api/v1/silver/orders/{order_id}` | Détail d'une commande par PK | `include_deleted` |
| `GET` | `/api/v1/silver/order-items` | Lignes de commande | `order_id`, `product_id`, `include_deleted`, `limit`, `offset` |
| `GET` | `/api/v1/silver/customers` | Clients | `segment`, `country_code`, `include_deleted`, `limit`, `offset` |
| `GET` | `/api/v1/silver/products` | Catalogue produits | `category`, `is_active`, `include_deleted`, `limit`, `offset` |
| `GET` | `/api/v1/silver/reconciliation` | **KPIs ECO-06 en direct** (`revenue_orders`, `revenue_total`, statuts) | — |
| `GET` | `/api/v1/silver/quality` | Rapports d'audit qualité par table | — |

> **💡 Intégration Grafana** : utilisez le plugin **`Infinity`** (`yesoreyeram-infinity-datasource`) pointant vers `http://host.docker.internal:8000/api/v1/silver/reconciliation` et `/quality` pour afficher immédiatement les KPIs ECO-06 et le monitoring qualité !

---

## ⏱️ Apache Iceberg : Time Travel & Maintenance

```sql
-- Lecture d'un snapshot historique (ex. snapshot orders vérifié)
SELECT count(*)
FROM lake.silver.orders VERSION AS OF 2792000945757586543
WHERE NOT is_deleted;  -- 8 291 commandes

-- Compaction des petits fichiers Parquet
CALL lake.system.rewrite_data_files(table => 'silver.orders');

-- Expiration des snapshots anciens (rétention configurable)
CALL lake.system.expire_snapshots(
    table => 'silver.orders',
    older_than => TIMESTAMP '2026-11-01 00:00:00'
);
```

---

## 📁 Structure du Repository

```text
shopnova-silver-layer/
├── configs/
│   ├── schemas/                 # Contrats YAML canoniques (orders, order_items, customers, products)
│   └── quality_rules/           # Règles Data Quality YAML (5 dimensions)
├── docker/spark/
│   ├── conf/spark-defaults.conf # Catalogue REST 'lake', S3A MinIO, timezone UTC
│   └── scripts/                 # Tests E2E PySpark conteneurisés
├── docs/                        # Guides détaillés Phases 1–6 & source LaTeX du tableau PDF
├── src/
│   ├── adapters/                # Phase 2 : Lecteurs CSV, JSON CDC, Parquet, Iceberg
│   ├── schemas/                 # Phase 3 : SchemaManager (payload.after/before) & cast strict
│   ├── transformers/            # Phase 4 : Déduplication _event_id + LSN & règles métier
│   ├── quality/                 # Phase 5 : DataQualityEngine & QuarantineManager
│   ├── storage/                 # Phase 6 : IcebergTableManager, IcebergWriter (MOR), TimeTravel
│   ├── orchestrator/            # Phase 7 : SilverPipelineOrchestrator & CLI
│   └── api/                     # Phase 8 : FastAPI REST (PyArrow / PyIceberg)
├── tests/
│   ├── unit/                    # 33 tests unitaires (100 % passés)
│   └── integration/             # 3 tests d'intégration Docker (100 % passés)
├── BRONZE_ADAPTABILITY_GUIDE.md # Architecture de découplage Bronze -> Silver
├── GOLD_HANDOFF.md              # Contrat de données & guide pour l'équipe Gold
├── PHASE_0_EXECUTION.md … PHASE_9_EXECUTION.md
├── docker-compose.yml           # MinIO + Iceberg REST + Spark 3.5
└── Makefile                     # Automatisation (setup, lint, test, run-bronze-*, api-*)
```

---

## 🛠️ Stack Technologique

| Couche | Technologie |
| :--- | :--- |
| **Langage** | Python 3.10+ (venv / `.venv`) |
| **Traitement distribué** | Apache Spark 3.5 / PySpark |
| **Format de table** | Apache Iceberg v2 (`format-version=2`, `merge-on-read`, ZSTD) |
| **Stockage objet** | MinIO (API S3 path-style) |
| **API REST** | FastAPI, Uvicorn, Pydantic v2, PyArrow, PyIceberg |
| **Conteneurisation** | Docker & Docker Compose v2 |
| **Qualité & CI locale** | Pytest, Black, Flake8, Conventional Commits |

---

## 🤝 Équipe & Documentation

* **Auteur (Couche Silver)** : Anas HADDOU — 3ᵉ année Génie Informatique, EMG Rabat
* **Encadrant** : Prof. M. KHALD
* **Guides clés** :
  * [GOLD_HANDOFF.md](GOLD_HANDOFF.md) — Contrat & chiffres de référence pour l'équipe Gold
  * [BRONZE_ADAPTABILITY_GUIDE.md](BRONZE_ADAPTABILITY_GUIDE.md) — Stratégie de découplage Bronze ➔ Silver
  * [docs/ShopNova_Tableau_Avancement_Phases.tex](docs/ShopNova_Tableau_Avancement_Phases.tex) — Source LaTeX du tableau de bord final (PDF)

<div align="center">

**Conventional Commits** : `feat(scope):` · `fix(scope):` · `test(scope):` · `docs(scope):` · `build(docker):`

</div>
