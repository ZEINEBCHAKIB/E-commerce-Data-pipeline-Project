"""
DAG de transformation : validation par data contract, nettoyage ETL,
chargement staging, UPSERT des dimensions et construction des marts ELT.

Déclenché par l'Asset `raw_transactions` (découplage avec retail_ingestion),
ou manuellement via le paramètre `run_date`.
"""
import logging
from contextlib import closing
from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Asset, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from audit.logger import airflow_failure_callback, build_quality_report, record_run
from transformations import mart, staging
from validation.contract import ContractViolation

log = logging.getLogger(__name__)

RAW_TRANSACTIONS = Asset("raw_transactions")

default_args = {
    "owner": "etudiant",
    "retries": 1,
    "retry_delay": timedelta(seconds=20),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": airflow_failure_callback,
}


def _connexion():
    return PostgresHook(postgres_conn_id="warehouse_db").get_conn()


@dag(
    dag_id="retail_transformation",
    description="Validation (data contracts), nettoyage ETL vers staging et construction des marts",
    schedule=[RAW_TRANSACTIONS],
    start_date=datetime(2009, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "run_date": "",  # optionnel en lancement manuel (AAAA-MM-JJ)
    },
    tags=["retail", "transformation", "etl", "elt"],
)
def retail_transformation():

    @task
    def get_days_to_process() -> list[str]:
        """Résout les jours à traiter (paramètre manuel, métadonnée Asset, ou watermark)."""
        ctx = get_current_context()
        param_date = (ctx["params"].get("run_date") or "").strip()
        if param_date:
            try:
                datetime.strptime(param_date, "%Y-%m-%d")
            except ValueError:
                raise AirflowFailException(f"run_date invalide : '{param_date}' (format AAAA-MM-JJ)")
            log.info("Jour fourni manuellement : %s", param_date)
            return [param_date]

        jours_asset: list[str] = []
        trigger_events = ctx.get("triggering_asset_events")
        if trigger_events is not None:
            try:
                events = trigger_events[RAW_TRANSACTIONS]
            except KeyError:
                events = ()
            for ev in events:
                extra = getattr(ev, "extra", None) or {}
                if extra.get("file_date"):
                    jours_asset.append(extra["file_date"])

        if jours_asset:
            jours = sorted(set(jours_asset))
            log.info("Jours extraits de l'événement Asset : %s", jours)
            return jours

        with closing(_connexion()) as conn:
            jours = staging.get_days_to_process(conn)
        log.info("Jours détectés par watermark (raw absent de staging) : %s", jours)
        return jours

    @task
    def validate_input_contract(jours: list[str]) -> list[str]:
        """Valide le contrat d'entrée (transactions_raw_v1.yaml) pour chaque jour."""
        if not jours:
            log.info("Aucun jour à valider.")
            return []
        with closing(_connexion()) as conn:
            for jour in jours:
                try:
                    res = staging.validate_raw_day(conn, jour)
                except ContractViolation as exc:
                    raise AirflowFailException(str(exc)) from exc
                log.info("Contrat d'entrée OK pour %s : %s", jour, res)
        return jours

    @task
    def clean_and_stage(jours: list[str]) -> list[dict]:
        """Nettoie les données (ETL pandas) et recharge staging en transaction."""
        if not jours:
            log.info("Aucun jour à nettoyer.")
            return []
        resultats = []
        with closing(_connexion()) as conn:
            for jour in jours:
                try:
                    res = staging.load_staging_for_day(conn, jour)
                except ContractViolation as exc:
                    raise AirflowFailException(str(exc)) from exc
                record_run(
                    conn,
                    "retail_transformation",
                    "clean_and_stage",
                    jour,
                    "SUCCESS",
                    rows_in=res["raw"],
                    rows_out=res["clean"],
                    message=f"rejected={res['rejected']}",
                )
                resultats.append(res)
        return resultats

    @task
    def validate_output_contract(resultats: list[dict]) -> list[dict]:
        """Valide le contrat de sortie sur staging.transactions_clean."""
        if not resultats:
            return []
        with closing(_connexion()) as conn:
            for res in resultats:
                jour = res["jour"]
                if res["clean"] == 0:
                    continue
                try:
                    nb = staging.validate_staging_day(conn, jour)
                except ContractViolation as exc:
                    raise AirflowFailException(str(exc)) from exc
                log.info("Contrat de sortie OK pour %s (%d lignes valides)", jour, nb)
        return resultats

    @task
    def reconcile_counts(resultats: list[dict]) -> list[dict]:
        """Vérifie l'invariant clean + rejetées = raw pour chaque jour traité."""
        for res in resultats:
            if res["clean"] + res["rejected"] != res["raw"]:
                raise AirflowFailException(
                    f"Écart de réconciliation pour {res['jour']} : "
                    f"{res['clean']} + {res['rejected']} != {res['raw']}"
                )
            log.info(
                "Réconciliation OK pour %s : %d brutes = %d valides + %d rejetées",
                res["jour"], res["raw"], res["clean"], res["rejected"],
            )
        return resultats

    @task
    def upsert_dimensions() -> dict[str, int]:
        """Met à jour mart.dim_products et mart.dim_customers par UPSERT depuis raw."""
        ctx = get_current_context()
        with closing(_connexion()) as conn:
            res = mart.upsert_dimensions(conn)
            record_run(
                conn,
                "retail_transformation",
                "upsert_dimensions",
                ctx.get("logical_date"),
                "SUCCESS",
                rows_out=res["dim_products"] + res["dim_customers"],
                message=f"products={res['dim_products']}, customers={res['dim_customers']}",
            )
        log.info("Dimensions UPSERT OK : %s", res)
        return res

    @task
    def build_fact_sales(resultats: list[dict]) -> list[str]:
        """Alimente mart.fact_sales (ELT SQL) pour chaque jour traité."""
        if not resultats:
            log.info("Aucun jour à charger dans mart.fact_sales.")
            return []
        jours = [res["jour"] for res in resultats]
        with closing(_connexion()) as conn:
            for jour in jours:
                nb = mart.build_fact_sales_for_day(conn, jour)
                record_run(conn, "retail_transformation", "build_fact_sales", jour, "SUCCESS", rows_out=nb)
                log.info("mart.fact_sales OK pour %s (%d lignes)", jour, nb)
        return jours

    @task
    def build_aggregates(jours: list[str]) -> None:
        """Reconstruit les tables agrégées du mart (ELT SQL) pour les jours traités."""
        if not jours:
            log.info("Aucun jour à agréger dans mart.")
            return
        with closing(_connexion()) as conn:
            for jour in jours:
                mart.build_aggregates_for_day(conn, jour)
                bilan = build_quality_report(conn, jour)
                record_run(
                    conn,
                    "retail_transformation",
                    "build_aggregates",
                    jour,
                    "SUCCESS",
                    rows_in=bilan["raw"],
                    rows_out=bilan["fact_sales"],
                    message=f"reject_rate={bilan['reject_rate']:.2%}",
                )
                log.info("Agrégats mart OK pour %s | Bilan qualité : %s", jour, bilan)

    jours = get_days_to_process()
    jours_valides = validate_input_contract(jours)
    res_stage = clean_and_stage(jours_valides)
    res_clean = validate_output_contract(res_stage)
    res_ok = reconcile_counts(res_clean)

    dims = upsert_dimensions()
    jours_fact = build_fact_sales(res_ok)
    res_ok >> dims
    agg = build_aggregates(jours_fact)
    dims >> agg


retail_transformation()
