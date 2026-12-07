# E-Commerce Data Pipeline Project

Pipeline de données complet sur le jeu **Online Retail II** construit avec **Apache Airflow 3**, **PostgreSQL 16**, **Pandas**, **Docker Compose** et **Power BI** (étapes 1 à 13).

## Architecture globale

```
Sources (CSV journaliers, Catalogue TXT, API Frankfurter, CRM SQL)
   │
   ▼  [DAG: retail_ingestion]  (retries, backoff, timeout, audit)
Couche RAW (PostgreSQL: raw.*) ──(Asset: raw_transactions)──┐
                                                             ▼
Couche STAGING (PostgreSQL: staging.*)  ◄── [DAG: retail_transformation]
   │   • Validation Data Contracts YAML (config/contracts/)
   │   • Nettoyage & classification ETL (src/transformations/cleaning.py)
   │   • Réconciliation stricte : clean + rejected = raw
   ▼
Couche MART (PostgreSQL: mart.*)
   │   • Dimensions par UPSERT (mart.dim_products, mart.dim_customers)
   │   • Faits & agrégats ELT SQL (sql/elt/01_fact_sales.sql, 02_aggregates.sql)
   │   • Vues analytiques Power BI (sql/powerbi_views.sql -> mart.v_*)
   ▼
Power BI Desktop (connexion PostgreSQL localhost:5433 ou export CSV)
```

Modules transverses :
- **Audit & observabilité (étape 9)** : journalisation des exécutions, échecs (`on_failure_callback`) et métriques de lignes dans `audit.pipeline_runs` ([src/audit/logger.py](src/audit/logger.py)) ; `retries`, `retry_exponential_backoff` et `execution_timeout` sur chaque DAG.
- **Backfill & reprise après panne (étape 10)** : retraitement idempotent sur plage de dates ([src/ingestion/backfill.py](src/ingestion/backfill.py)).
- **Streaming simulé (étape 11)** : micro-lots incrémentaux avec checkpoint (`audit.stream_checkpoint`) et fenêtres temporelles (`mart.stream_sales_window`) via [src/streaming/processor.py](src/streaming/processor.py) et [dags/retail_streaming.py](dags/retail_streaming.py).
- **Power BI (étape 12)** : vues analytiques `mart.v_*` ([sql/powerbi_views.sql](sql/powerbi_views.sql)) et export CSV ([src/export/powerbi_export.py](src/export/powerbi_export.py)).

## Structure du dépôt

- `config/contracts/` : Data Contracts YAML (`transactions_raw_v1.yaml`, `transactions_clean_v1.yaml`)
- `dags/` : `hello_airflow.py`, `retail_ingestion.py`, `retail_transformation.py`, `retail_streaming.py`
- `sql/` : DDL (`init/01_schemas.sql`, `create_tables.sql`, `create_staging_mart.sql`, `crm_customers.sql`), ELT (`elt/01_fact_sales.sql`, `elt/02_aggregates.sql`), simulation CRM (`simulate_crm_changes.sql`), vues Power BI (`powerbi_views.sql`)
- `src/ingestion/` : génération des sources (`make_sources.py`), loaders idempotents (`loaders.py`), backfill (`backfill.py`)
- `src/validation/` : moteur de validation des Data Contracts (`contract.py`)
- `src/transformations/` : nettoyage ETL (`cleaning.py`), staging (`staging.py`), UPSERT & ELT (`mart.py`)
- `src/audit/` : audit `audit.pipeline_runs` et bilan qualité (`logger.py`)
- `src/streaming/` : processeur de micro-lots (`processor.py`)
- `src/export/` : création des vues Power BI et export CSV (`powerbi_export.py`)
- `tests/` : tests unitaires et d'intégration (`pytest`)
- `docs/` : [guide de démonstration et captures pour le rendu](docs/demo_guide.md)

## Démarrage rapide

```bash
# 1. Démarrer la stack Airflow + PostgreSQL warehouse
docker compose up -d

# 2. Vérifier la suite de tests complète (unitaires + intégration PostgreSQL)
docker compose exec -T airflow-worker pytest -v /opt/airflow/tests

# 3. Vérifier l'absence d'erreurs d'import de DAGs
docker compose exec -T airflow-worker airflow dags list-import-errors
```

## Exécution des étapes clés

### Ingestion & Transformation (étapes 6–8)
- Airflow UI : `http://localhost:8080`
- Lancer `retail_ingestion` avec `{"run_date": "2009-12-01"}` -> publie l'Asset `raw_transactions` -> déclenche automatiquement `retail_transformation`.
- Démo UPSERT :
  1. Lancer `retail_ingestion` avec `{"run_date": "2009-12-01", "catalogue_file": "catalogue_produits_v2.txt"}` (50 prix modifiés + 20 nouveaux produits).
  2. Appliquer [sql/simulate_crm_changes.sql](sql/simulate_crm_changes.sql) sur `crm.customers` puis relancer l'ingestion & transformation : seuls les clients/produits modifiés voient leur `updated_at` mis à jour.

### Backfill historique (étape 10)
```bash
docker compose exec -T airflow-worker python -m ingestion.backfill --start 2009-12-01 --end 2009-12-10
```

### Streaming simulé (étape 11)
```bash
docker compose exec -T airflow-worker airflow dags test retail_streaming \
  -c '{"source_file": "transactions_2009-12-01.csv", "batch_size": 500, "window_minutes": 15}'
```

### Connexion Power BI (étape 12)
- **Option A — Connexion directe PostgreSQL** :
  - Serveur : `localhost:5433`
  - Base de données : `retail_dw`
  - Utilisateur / mot de passe : `retail` / `retail`
  - Vues recommandées dans le schéma `mart` : `v_sales_enriched`, `v_daily_kpis`, `v_monthly_country`, `v_top_products`, `v_returns_summary`, `v_data_quality_daily`, `v_stream_windows`, `dim_products`, `dim_customers`.
- **Option B — Export CSV (si connecteur PostgreSQL indisponible)** :
  ```bash
  docker compose exec -T airflow-worker python -m export.powerbi_export
  # Fichiers générés dans data/processed/powerbi/*.csv
  ```

## Démonstrations & captures (étape 13)

Voir la checklist détaillée dans [docs/demo_guide.md](docs/demo_guide.md).
