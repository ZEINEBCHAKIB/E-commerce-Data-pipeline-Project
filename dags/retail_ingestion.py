"""
DAG d'ingestion : quatre sources vers la couche raw.

  check_file --+--> ingest_transactions --+
               +--> no_file_today --------+
  ingest_catalogue -----------------------+--> ingestion_terminee
  ingest_exchange_rates ------------------+
  ingest_crm_customers -------------------+

Toute la logique est dans src/ingestion/loaders.py (inchangé) : ici on ne fait que
décrire l'enchaînement, les retries et les timeouts.
"""
import os
from contextlib import closing

from audit.failure import tracer_echec
from audit.logger import record_run
from db import get_connection
from ingestion import loaders
from orchestrator import DAG

# Délai avant un retry (secondes). Il double à chaque nouvelle tentative (backoff).
DELAI = float(os.environ.get("PIPELINE_RETRY_DELAY", "5"))

dag = DAG(
    "retail_ingestion",
    schedule="every:10",            # simulation accélérée : un jour de données toutes les 10 s
    start_date="2009-12-01",        # remplacer par schedule="@daily" pour un usage réel
    emits=["raw_transactions"],     # événement qui déclenchera retail_transformation
    params={"catalogue_file": "catalogue_produits.txt"},
    on_failure=tracer_echec,
)


@dag.task(branch=True)
def check_file(ctx):
    """La boutique ne vend pas tous les jours : sans fichier, on saute l'ingestion CSV."""
    if loaders.fichier_du_jour(ctx.run_date).exists():
        return "ingest_transactions"
    return "no_file_today"


@dag.task(after=[check_file], retries=2, retry_delay=DELAI, backoff=True, timeout=300)
def ingest_transactions(ctx):
    with closing(get_connection()) as conn:
        nb = loaders.load_transactions(conn, ctx.run_date)
        record_run(conn, "retail_ingestion", "ingest_transactions", ctx.run_date, "SUCCESS", rows_out=nb)
    return nb


@dag.task(after=[check_file])
def no_file_today(ctx):
    ctx.log.info("Aucun fichier de transactions pour le %s : jour sans vente, rien à charger.", ctx.run_date)


@dag.task(retries=2, retry_delay=DELAI, backoff=True, timeout=300)
def ingest_catalogue(ctx):
    nom = ctx.params.get("catalogue_file") or "catalogue_produits.txt"
    with closing(get_connection()) as conn:
        nb = loaders.load_catalogue(conn, nom)
        record_run(conn, "retail_ingestion", "ingest_catalogue", ctx.run_date, "SUCCESS", rows_out=nb, message=nom)
    return nb


@dag.task(retries=3, retry_delay=DELAI, backoff=True, timeout=60)
def ingest_exchange_rates(ctx):
    """API Frankfurter : la tâche la plus fragile (réseau), donc 3 retries."""
    with closing(get_connection()) as conn:
        nb = loaders.load_exchange_rates(conn, ctx.run_date)
        record_run(conn, "retail_ingestion", "ingest_exchange_rates", ctx.run_date, "SUCCESS", rows_out=nb)
    return nb


@dag.task(retries=2, retry_delay=DELAI, backoff=True, timeout=300)
def ingest_crm_customers(ctx):
    with closing(get_connection()) as conn:
        nb = loaders.load_crm_customers(conn)
        record_run(conn, "retail_ingestion", "ingest_crm_customers", ctx.run_date, "SUCCESS", rows_out=nb)
    return nb


@dag.task(after=[ingest_transactions, no_file_today, ingest_catalogue, ingest_exchange_rates, ingest_crm_customers],
          trigger_rule="none_failed")
def ingestion_terminee(ctx):
    ctx.log.info("Ingestion terminée pour le %s.", ctx.run_date)
    return ctx.run_date
