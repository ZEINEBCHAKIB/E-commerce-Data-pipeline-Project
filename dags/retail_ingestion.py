"""
DAG d'ingestion : quatre sources vers la couche raw.

  resolve_run_date -> check_file --+--> ingest_transactions --+
                                   +--> no_file_today --------+
  ingest_catalogue ---------------------------------------------+--> ingestion_terminee
  ingest_exchange_rates ----------------------------------------+
  ingest_crm_customers -----------------------------------------+

Le fichier reste court : la logique est dans src/ingestion/loaders.py.
Rien de lourd au niveau global (le scheduler relit ce fichier en permanence).
"""
import logging
from contextlib import closing
from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Asset, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from audit.logger import airflow_failure_callback, record_run
from ingestion import loaders

log = logging.getLogger(__name__)

# Asset publié quand des transactions ont été chargées : le DAG de transformation
# s'y abonnera (découplage : les deux DAGs ne se connaissent pas).
RAW_TRANSACTIONS = Asset("raw_transactions")

default_args = {
    "owner": "etudiant",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=5),
    "on_failure_callback": airflow_failure_callback,
}


def _connexion():
    return PostgresHook(postgres_conn_id="warehouse_db").get_conn()


@dag(
    dag_id="retail_ingestion",
    description="Ingestion quotidienne : CSV, catalogue TXT, API, base SQL vers raw",
    schedule="@daily",
    start_date=datetime(2009, 12, 1),
    catchup=False,          # le retraitement du passé se fait par backfill (étape 10)
    max_active_runs=1,
    default_args=default_args,
    params={
        "run_date": "",                                  # AAAA-MM-JJ, pour un lancement manuel
        "catalogue_file": "catalogue_produits.txt",      # passer à catalogue_produits_v2.txt pour l'UPSERT
    },
    tags=["retail", "ingestion"],
)
def retail_ingestion():

    @task
    def resolve_run_date() -> str:
        """Jour à traiter : le paramètre run_date s'il est renseigné, sinon la date logique."""
        contexte = get_current_context()
        run_date = (contexte["params"].get("run_date") or "").strip()
        if run_date:
            try:
                datetime.strptime(run_date, "%Y-%m-%d")
            except ValueError:
                raise AirflowFailException(f"run_date invalide : '{run_date}' (format AAAA-MM-JJ)")
            return run_date
        logical_date = contexte.get("logical_date")
        if logical_date is None:
            raise AirflowFailException("Aucune date : renseigne run_date dans le formulaire de lancement.")
        return logical_date.strftime("%Y-%m-%d")

    @task.branch
    def check_file(run_date: str) -> str:
        """La boutique ne vend pas tous les jours : sans fichier, on saute l'ingestion CSV."""
        if loaders.fichier_du_jour(run_date).exists():
            return "ingest_transactions"
        return "no_file_today"

    @task(outlets=[RAW_TRANSACTIONS])
    def ingest_transactions(run_date: str, *, outlet_events=None) -> int:
        with closing(_connexion()) as conn:
            nb = loaders.load_transactions(conn, run_date)
            record_run(conn, "retail_ingestion", "ingest_transactions", run_date, "SUCCESS", rows_out=nb)
        if outlet_events is not None:
            outlet_events[RAW_TRANSACTIONS].extra = {"file_date": run_date}
        return nb

    @task
    def no_file_today(run_date: str) -> None:
        log.info("Aucun fichier de transactions pour le %s : jour sans vente, rien à charger.", run_date)

    @task
    def ingest_catalogue() -> int:
        ctx = get_current_context()
        nom = ctx["params"].get("catalogue_file") or "catalogue_produits.txt"
        with closing(_connexion()) as conn:
            nb = loaders.load_catalogue(conn, nom)
            record_run(
                conn,
                "retail_ingestion",
                "ingest_catalogue",
                ctx.get("logical_date"),
                "SUCCESS",
                rows_out=nb,
                message=nom,
            )
            return nb

    @task(retries=3)
    def ingest_exchange_rates(run_date: str) -> int:
        with closing(_connexion()) as conn:
            nb = loaders.load_exchange_rates(conn, run_date)
            record_run(conn, "retail_ingestion", "ingest_exchange_rates", run_date, "SUCCESS", rows_out=nb)
            return nb

    @task
    def ingest_crm_customers() -> int:
        ctx = get_current_context()
        with closing(_connexion()) as conn:
            nb = loaders.load_crm_customers(conn)
            record_run(conn, "retail_ingestion", "ingest_crm_customers", ctx.get("logical_date"), "SUCCESS", rows_out=nb)
            return nb

    @task(trigger_rule="none_failed")
    def ingestion_terminee(run_date: str) -> None:
        log.info("Ingestion terminée pour le %s.", run_date)

    jour = resolve_run_date()
    choix = check_file(jour)
    transactions = ingest_transactions(jour)
    pas_de_fichier = no_file_today(jour)
    choix >> [transactions, pas_de_fichier]

    catalogue = ingest_catalogue()
    taux = ingest_exchange_rates(jour)
    clients = ingest_crm_customers()

    [transactions, pas_de_fichier, catalogue, taux, clients] >> ingestion_terminee(jour)


retail_ingestion()
