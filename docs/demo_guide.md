# Guide de démonstration et captures pour le rendu

> Toutes les commandes ci-dessous s'exécutent dans **WSL** à la racine du projet, avec l'environnement virtuel activé (`source .venv/bin/activate`) et PostgreSQL démarré (`sudo service postgresql start`).

---

## 1. Vue d'ensemble du moteur et démo rapide (`demo_pipeline`)

```bash
# Lister les DAGs détectés, leur planning et leurs liens événementiels
python -m orchestrator list

# Scénario nominal : retry avec backoff sur appel_api + branche conditionnelle
python -m orchestrator run demo_pipeline --date 2009-12-01

# Scénario timeout : charger_ventes dépasse timeout=2s et est tuée par le moteur
python -m orchestrator run demo_pipeline --date 2009-12-02 --param simuler_timeout=oui

# Scénario panne puis reprise (resume) : seules les tâches non réussies repartent
DEMO_PANNE=1 python -m orchestrator run demo_pipeline --date 2009-12-03
python -m orchestrator status --dag demo_pipeline
python -m orchestrator resume <run_id_en_echec>
```

---

## 2. Démo Batch, Découplage, Data Contracts, Idempotence & Jour sans fichier

```bash
# 1. Date avec fichier (2009-12-01) :
#    retail_ingestion charge 4 sources -> émet raw_transactions -> déclenche retail_transformation
python -m orchestrator run retail_ingestion --date 2009-12-01

# 2. Idempotence : relancer le même jour remplace les lignes sans doublon
python -m orchestrator run retail_ingestion --date 2009-12-01

# 3. Date sans fichier CSV (2009-12-12) :
#    branches no_file_today et no_data_today -> les deux DAGs réussissent sans erreur
python -m orchestrator run retail_ingestion --date 2009-12-12

# 4. Vérifier les couches raw, staging, mart et l'invariant clean + rejected = raw
PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -c "
SELECT
  (SELECT count(*) FROM raw.transactions WHERE file_date = '2009-12-01') AS raw,
  (SELECT count(*) FROM staging.transactions_clean WHERE file_date = '2009-12-01') AS clean,
  (SELECT count(*) FROM staging.transactions_rejected WHERE file_date = '2009-12-01') AS rejected;
SELECT * FROM mart.daily_sales ORDER BY sales_date;"
```

---

## 3. Démo UPSERT dimensions (`dim_products` & `dim_customers`)

```bash
# 1. Charger la v2 du catalogue (50 prix modifiés + 20 nouveaux produits)
#    L'événement raw_transactions déclenche automatiquement retail_transformation
python -m orchestrator run retail_ingestion --date 2009-12-01 --param catalogue_file=catalogue_produits_v2.txt

# 2. Simuler des modifications dans le CRM (2 updates + 3 inserts)
PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -f sql/simulate_crm_changes.sql

# 3. Relancer ingestion + transformation : seuls les enregistrements modifiés/ajoutés sont mis à jour
python -m orchestrator run retail_ingestion --date 2009-12-01

# 4. Vérifier les lignes mises à jour dans mart.dim_products et mart.dim_customers
PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -c "
SELECT count(*) FROM mart.dim_products WHERE stock_code LIKE '99%';
SELECT customer_id, country, segment, updated_at
FROM mart.dim_customers
WHERE customer_id IN (12347, 12348, 999001, 999002, 999003);"
```

---

## 4. Démo panne simulée, logs par tentative et reprise (`resume`)

1. **Simuler une panne** :
   - Sur `retail_transformation` : exécuter avec une date invalide (`--date bad-date`) — échec immédiat via `NonRetryableError` sans retries inutiles.
   - Ou sur `retail_ingestion` : reprendre un run échoué existant (ex. panne réseau API ou table `crm.customers` vide).
2. **Constater l'audit d'échec et les logs** :
   ```bash
   python -m orchestrator status --run-id <run_id>
   ls -la logs/
   PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -c "
   SELECT dag_id, task_id, logical_date, status, rows_in, rows_out, message, logged_at
   FROM audit.pipeline_runs ORDER BY run_id DESC LIMIT 15;"
   ```
3. **Reprendre après correction** :
   ```bash
   python -m orchestrator resume <run_id>
   python -m orchestrator status --run-id <run_id>
   ```

---

## 5. Démo Backfill et Planification (`scheduler`)

```bash
# Backfill sur une plage de dates (inclut le 2009-12-12 sans fichier)
python -m orchestrator backfill retail_ingestion --start 2009-12-10 --end 2009-12-13

# Relancer la même plage : les dates déjà réussies sont sautées (sauf avec --force)
python -m orchestrator backfill retail_ingestion --start 2009-12-10 --end 2009-12-13

# Planification automatique (penser à retirer le schedule de dags/demo_dag.py au préalable)
python -m orchestrator scheduler --duration 35
python -m orchestrator status --dag retail_ingestion
python -m orchestrator status --dag retail_transformation
```

---

## 6. Démo streaming simulé (`retail_streaming`)

Lancer 2 micro-lots successifs et observer l'avancement du checkpoint (`0 -> 500 -> 1000`) et l'accumulation dans `mart.stream_sales_window` :

```bash
python -m orchestrator run retail_streaming --param source_file=transactions_2009-12-01.csv --param batch_size=500
python -m orchestrator run retail_streaming --param source_file=transactions_2009-12-01.csv --param batch_size=500

PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -c "
SELECT * FROM audit.stream_checkpoint;
SELECT * FROM mart.stream_sales_window ORDER BY window_start LIMIT 10;"
```

---

## 7. Configuration du tableau de bord Power BI

1. Appliquer les vues analytiques et (en option) générer les CSV de secours :
   ```bash
   PGPASSWORD=retail psql -h localhost -U retail -d retail_dw -f sql/powerbi_views.sql
   PYTHONPATH=src python -m export.powerbi_export
   ```
2. Ouvrir **Power BI Desktop** -> *Obtenir des données* -> **Base de données PostgreSQL** (`localhost:5432`, base `retail_dw`, mode *Importer*), ou importer les CSV depuis `data/processed/powerbi/`.
3. Charger les tables/vues : `v_sales_enriched`, `v_daily_kpis`, `v_monthly_country`, `v_top_products`, `v_returns_summary`, `v_data_quality_daily`, `v_stream_windows`, `dim_products`, `dim_customers`.
4. Mesures DAX utiles :
   - `CA Total GBP = SUM(v_sales_enriched[amount_gbp])`
   - `CA Total EUR = SUM(v_sales_enriched[amount_eur])`
   - `Nb Factures = DISTINCTCOUNT(v_sales_enriched[invoice_no])`
   - `Panier Moyen GBP = DIVIDE([CA Total GBP], [Nb Factures], 0)`
   - `Taux Rejet % = AVERAGE(v_data_quality_daily[reject_rate_pct])`
5. Pages suggérées :
   - **Page 1 — Vue Exécutive** : cartes KPI (CA GBP/EUR/USD, Nb Factures, Panier Moyen), courbe CA journalier (`v_daily_kpis`), Top 10 produits (`v_top_products`).
   - **Page 2 — Géographie & Clients** : carte/barres par pays (`v_monthly_country`), répartition par segment CRM (`customer_segment`).
   - **Page 3 — Qualité, Retours & Streaming** : taux de rejet quotidien (`v_data_quality_daily`), taux de retour (`v_returns_summary`), ventes temps réel (`v_stream_windows`).

---

## 8. Checklist des captures d'écran à inclure dans le rendu

1. **Orchestrateur CLI** : sorties de `python -m orchestrator list`, `status --dag ...` et `status --run-id ...` (dont un `resume` après panne).
2. **Découplage & logs** : exécution montrant `retail_ingestion` déclenchant `retail_transformation` via `raw_transactions`, et arborescence `logs/<dag>/<run_id>/<tache>/tentative_*.log`.
3. **Tests automatisés** : sortie complète de `pytest -v` (tous les tests `PASSED`).
4. **PostgreSQL — Couches & Audit** : requêtes sur `mart.daily_sales`, `audit.pipeline_runs` et `audit.stream_checkpoint` (`0 -> 500 -> 1000`).
5. **Backfill & Scheduler** : sortie de `backfill` (exécutés vs sautés) et runs générés par `scheduler`.
6. **Power BI Desktop** : vue du modèle en étoile + 2–3 captures des pages du dashboard.
