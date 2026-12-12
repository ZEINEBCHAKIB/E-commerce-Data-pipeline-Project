# E-Commerce Data Pipeline Project

Pipeline de données complet sur le jeu **Online Retail II** construit avec un **orchestrateur Python maison (`orchestrator/`)**, **PostgreSQL** (natif sous WSL/Linux), **Pandas** et **Power BI**.

## Architecture globale

```
Sources (CSV journaliers, Catalogue TXT, API Frankfurter, CRM SQL)
   │
   ▼  [DAG: retail_ingestion]  (branches, retries, backoff, timeout, audit)
Couche RAW (PostgreSQL: raw.*) ──(Événement: raw_transactions)──┐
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
Power BI Desktop (connexion PostgreSQL localhost:5432 ou export CSV)
```

Fonctionnalités clés :
- **Orchestrateur Python maison ([orchestrator/](orchestrator/))** : moteur de DAGs (`@dag.task`), graphe topologique, exécution isolée par sous-processus (`fork` sous Linux/WSL), `retries` avec `backoff` exponentiel, `timeout`, branches conditionnelles (`branch=True`), `trigger_rule` (`all_success`, `none_failed`, `all_done`), reprise sur panne (`resume`), `backfill` idempotent, planificateur (`scheduler`) et découplage par événements (`emits` / `subscribes`).
- **Audit & observabilité** : un fichier de log par tentative dans `logs/` + traçabilité dans `audit.pipeline_runs` ([src/audit/logger.py](src/audit/logger.py), [src/audit/failure.py](src/audit/failure.py)) ; état d'exécution persisté dans `orchestrator_state.db` (SQLite par défaut, ou schéma `audit` de PostgreSQL avec `--state postgres`).
- **Data Contracts & réconciliation** : contrats YAML d'entrée et de sortie ([config/contracts/](config/contracts/)) validés par [src/validation/contract.py](src/validation/contract.py), avec échec immédiat sans retry (`NonRetryableError`) en cas de violation.
- **Streaming simulé** : micro-lots incrémentaux avec checkpoint (`audit.stream_checkpoint`) et fenêtres temporelles (`mart.stream_sales_window`) via [src/streaming/processor.py](src/streaming/processor.py) et [dags/retail_streaming.py](dags/retail_streaming.py).
- **Power BI** : vues analytiques `mart.v_*` ([sql/powerbi_views.sql](sql/powerbi_views.sql)) et export CSV de secours ([src/export/powerbi_export.py](src/export/powerbi_export.py)).

## Structure du dépôt

- `orchestrator/` : moteur d'orchestration (`core.py`, `runner.py`, `state.py`, `engine.py`, `scheduler.py`, `cli.py`)
- `dags/` : `demo_dag.py`, `retail_ingestion.py`, `retail_transformation.py`, `retail_streaming.py`
- `config/contracts/` : Data Contracts YAML (`transactions_raw_v1.yaml`, `transactions_clean_v1.yaml`)
- `sql/` : DDL (`init/01_schemas.sql`, `create_tables.sql`, `create_staging_mart.sql`, `crm_customers.sql`), ELT (`elt/01_fact_sales.sql`, `elt/02_aggregates.sql`), simulation CRM (`simulate_crm_changes.sql`), vues Power BI (`powerbi_views.sql`)
- `scripts/` : installation PostgreSQL dans WSL (`setup_postgres_wsl.sh`)
- `src/db.py` : connexion PostgreSQL (`get_connection()`, défaut `postgresql://retail:retail@localhost:5432/retail_dw`)
- `src/ingestion/` : génération des sources (`make_sources.py`), loaders idempotents (`loaders.py`), utilitaire backfill (`backfill.py`)
- `src/validation/` : moteur de validation des Data Contracts (`contract.py`)
- `src/transformations/` : nettoyage ETL (`cleaning.py`), staging (`staging.py`), UPSERT & ELT (`mart.py`)
- `src/audit/` : audit `audit.pipeline_runs`, bilan qualité (`logger.py`) et callback d'échec (`failure.py`)
- `src/streaming/` : processeur de micro-lots (`processor.py`)
- `src/export/` : création des vues Power BI et export CSV (`powerbi_export.py`)
- `tests/` : tests unitaires et d'intégration (`pytest`)
- `docs/` : [guide de démonstration et captures pour le rendu](docs/demo_guide.md)

## Démarrage rapide (WSL / Linux)

> Le moteur utilise `multiprocessing.get_context("fork")` pour appliquer les timeouts par tâche : il s'exécute sous **WSL** ou **Linux** (pas sous Windows natif).

```bash
# 1. Installer et démarrer PostgreSQL dans WSL (à ne faire qu'une fois)
bash scripts/setup_postgres_wsl.sh
# Après un redémarrage de WSL :
sudo service postgresql start

# 2. Activer l'environnement Python et installer les dépendances
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 3. Générer les sources et charger les clients CRM initiaux (si pas encore fait)
PYTHONPATH=src python -m ingestion.make_sources
PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -c "\copy crm.customers FROM 'data/crm/customers.csv' WITH (FORMAT csv, HEADER true)"

# 4. Vérifier les DAGs et lancer la suite de tests complète
python -m orchestrator list
pytest -v
```

## Exécution des étapes clés

### Ingestion & Transformation découplées
```bash
# Lance l'ingestion pour le 2009-12-01 ; en cas de succès, l'événement `raw_transactions`
# déclenche automatiquement `retail_transformation` pour la même date.
python -m orchestrator run retail_ingestion --date 2009-12-01

# Consulter l'état des runs et des tâches
python -m orchestrator status --dag retail_ingestion
python -m orchestrator status --dag retail_transformation
python -m orchestrator status --run-id <run_id>
```

- **Jour sans fichier** (ex. `2009-12-12`) : `retail_ingestion` emprunte la branche `no_file_today` et `retail_transformation` emprunte `no_data_today` sans planter.
- **Reprise après panne** :
  ```bash
  python -m orchestrator resume <run_id>
  ```
- **Démo UPSERT** :
  1. `python -m orchestrator run retail_ingestion --date 2009-12-01 --param catalogue_file=catalogue_produits_v2.txt`
  2. `PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -f sql/simulate_crm_changes.sql`
  3. Relancer `python -m orchestrator run retail_ingestion --date 2009-12-01` : seuls les produits/clients modifiés ou ajoutés voient leur `updated_at` mis à jour.

### Backfill historique et planification
```bash
# Rejeu idempotent sur une plage de dates (les dates déjà réussies sont sautées, sauf avec --force)
python -m orchestrator backfill retail_ingestion --start 2009-12-01 --end 2009-12-10

# Planificateur en arrière-plan (ex. pendant 60 secondes)
python -m orchestrator scheduler --duration 60
```

### Streaming simulé (micro-lots)
```bash
python -m orchestrator run retail_streaming --param source_file=transactions_2009-12-01.csv --param batch_size=500 --param window_minutes=15
```

### Connexion Power BI
- **Option A — Connexion directe PostgreSQL** :
  - Appliquer les vues : `PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -f sql/powerbi_views.sql`
  - Serveur : `localhost:5432` | Base : `retail_dw` | Utilisateur / mot de passe : `retail` / `retail`
  - Vues/tables du schéma `mart` : `v_sales_enriched`, `v_daily_kpis`, `v_monthly_country`, `v_top_products`, `v_returns_summary`, `v_data_quality_daily`, `v_stream_windows`, `dim_products`, `dim_customers`.
- **Option B — Export CSV (si connecteur PostgreSQL indisponible)** :
  ```bash
  PYTHONPATH=src python -m export.powerbi_export
  # Fichiers générés dans data/processed/powerbi/*.csv
  ```

## Démonstrations & captures

Voir le guide détaillé dans [docs/demo_guide.md](docs/demo_guide.md).
