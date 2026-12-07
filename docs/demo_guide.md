# Guide de démonstration et captures pour le rendu (Étapes 12 & 13)

## 1. Démo UPSERT dimensions (Étape 8)

```bash
# 1. Charger la v2 du catalogue (50 prix modifiés + 20 nouveaux produits)
docker compose exec -T airflow-worker airflow dags test retail_ingestion \
  -c '{"run_date": "2009-12-01", "catalogue_file": "catalogue_produits_v2.txt"}'

# 2. Simuler des modifications dans le CRM (2 updates + 3 inserts)
docker compose exec -T warehouse psql -U retail -d retail_dw -f /opt/airflow/sql/simulate_crm_changes.sql

# 3. Relancer la transformation : seuls les enregistrements modifiés/ajoutés sont mis à jour
docker compose exec -T airflow-worker airflow dags test retail_transformation -c '{"run_date": "2009-12-01"}'

# 4. Vérifier les lignes mises à jour récemment dans mart.dim_products et mart.dim_customers
docker compose exec -T warehouse psql -U retail -d retail_dw -c \
  "SELECT count(*) FROM mart.dim_products WHERE stock_code LIKE '99%';
   SELECT customer_id, country, segment, updated_at FROM mart.dim_customers WHERE customer_id IN (12347, 12348, 999001, 999002, 999003);"
```

## 2. Démo panne simulée et reprise (Étape 10)

1. **Simuler une panne** : déclencher `retail_transformation` avec un `run_date` inexistant ou invalide (ex. `{"run_date": "bad-date"}`), ou injecter temporairement > 10 % de lignes invalides pour violer `transactions_raw_v1.yaml` (`max_reject_rate: 0.10`).
2. **Constater l'audit d'échec** :
   ```bash
   docker compose exec -T warehouse psql -U retail -d retail_dw -c \
     "SELECT dag_id, task_id, logical_date, status, message, logged_at FROM audit.pipeline_runs ORDER BY run_id DESC LIMIT 10;"
   ```
3. **Corriger et reprendre (idempotence)** : relancer le DAG ou le backfill sur la plage ; les lignes déjà traitées sont remplacées sans doublons.

## 3. Démo streaming simulé (Étape 11)

Lancer 2 micro-lots successifs et observer l'avancement du checkpoint (`0 -> 500 -> 1000`) et l'accumulation dans `mart.stream_sales_window` :

```bash
docker compose exec -T airflow-worker airflow dags test retail_streaming -c '{"source_file": "transactions_2009-12-01.csv", "batch_size": 500}'
docker compose exec -T warehouse psql -U retail -d retail_dw -c \
  "SELECT * FROM audit.stream_checkpoint; SELECT * FROM mart.stream_sales_window ORDER BY window_start LIMIT 10;"
```

## 4. Configuration du tableau de bord Power BI (Étape 12)

1. Ouvrir **Power BI Desktop** -> *Obtenir des données* -> **Base de données PostgreSQL** (`localhost:5433`, base `retail_dw`, mode *Importer*), ou importer les CSV depuis `data/processed/powerbi/`.
2. Charger les tables/vues : `v_sales_enriched`, `v_daily_kpis`, `v_monthly_country`, `v_top_products`, `v_returns_summary`, `v_data_quality_daily`, `v_stream_windows`, `dim_products`, `dim_customers`.
3. Mesures DAX utiles :
   - `CA Total GBP = SUM(v_sales_enriched[amount_gbp])`
   - `CA Total EUR = SUM(v_sales_enriched[amount_eur])`
   - `Nb Factures = DISTINCTCOUNT(v_sales_enriched[invoice_no])`
   - `Panier Moyen GBP = DIVIDE([CA Total GBP], [Nb Factures], 0)`
   - `Taux Rejet % = AVERAGE(v_data_quality_daily[reject_rate_pct])`
4. Pages suggérées :
   - **Page 1 — Vue Exécutive** : cartes KPI (CA GBP/EUR/USD, Nb Factures, Panier Moyen), courbe CA journalier (`v_daily_kpis`), Top 10 produits (`v_top_products`).
   - **Page 2 — Géographie & Clients** : carte/barres par pays (`v_monthly_country`), répartition par segment CRM (`customer_segment`).
   - **Page 3 — Qualité, Retours & Streaming** : taux de rejet quotidien (`v_data_quality_daily`), taux de retour (`v_returns_summary`), ventes temps réel (`v_stream_windows`).

## 5. Checklist des captures d'écran à inclure dans le rendu

1. **Docker Compose** : `docker compose ps` montrant les services sains (`healthy`).
2. **Airflow UI — Graphe des DAGs** : `retail_ingestion`, `retail_transformation` (lien Asset `raw_transactions`) et `retail_streaming` en vert (`success`).
3. **Tests automatisés** : sortie de `pytest -v /opt/airflow/tests` (tous les tests `PASSED`).
4. **PostgreSQL — Couches & Audit** : requêtes sur `mart.daily_sales`, `audit.pipeline_runs` et `audit.stream_checkpoint`.
5. **Power BI Desktop** : vue du modèle en étoile + 2–3 captures des pages du dashboard.
