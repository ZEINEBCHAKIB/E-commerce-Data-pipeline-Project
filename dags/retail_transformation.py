"""
DAG de transformation : validation par data contract, nettoyage ETL,
chargement staging, UPSERT des dimensions et construction des marts ELT.

  check_raw_data --+--> validate_input_contract -> clean_and_stage -> validate_output_contract
                   |      -> reconcile_counts --+--> upsert_dimensions --+
                   |                            +--> build_fact_sales ---+--> build_aggregates --+
                   +--> no_data_today -----------------------------------------------------------+--> transformation_terminee

Abonné à l'événement `raw_transactions` émis par `retail_ingestion`.
"""
import os
from contextlib import closing
from datetime import date

from audit.failure import tracer_echec
from audit.logger import build_quality_report, record_run
from db import get_connection
from orchestrator import DAG, NonRetryableError
from transformations import mart, staging
from validation.contract import ContractViolation

DELAI = float(os.environ.get("PIPELINE_RETRY_DELAY", "5"))

dag = DAG(
    "retail_transformation",
    subscribes=["raw_transactions"],
    start_date="2009-12-01",
    params={"run_date": ""},
    on_failure=tracer_echec,
)


def _jour_cible(ctx) -> str:
    """Résout et valide la date logique (paramètre manuel prioritaire, sinon ctx.run_date)."""
    jour = (ctx.params.get("run_date") or ctx.run_date or "").strip()
    try:
        date.fromisoformat(jour)
    except ValueError as exc:
        raise NonRetryableError(f"run_date invalide : '{jour}' (format attendu AAAA-MM-JJ)") from exc
    return jour


@dag.task(branch=True)
def check_raw_data(ctx):
    """Un jour sans fichier ne doit pas faire planter la transformation : on saute les tâches inutiles."""
    jour = _jour_cible(ctx)
    with closing(get_connection()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM raw.transactions WHERE file_date = %s LIMIT 1", (jour,))
            existe = cur.fetchone() is not None
    if existe:
        return "validate_input_contract"
    ctx.log.info("Aucune transaction brute dans raw.transactions pour le %s : transformation sautée.", jour)
    return "no_data_today"


@dag.task(after=[check_raw_data])
def no_data_today(ctx):
    jour = _jour_cible(ctx)
    ctx.log.info("Aucune donnée à transformer pour le %s.", jour)
    return {"jour": jour, "status": "no_data"}


@dag.task(after=[check_raw_data], retries=1, retry_delay=DELAI, backoff=True, timeout=300)
def validate_input_contract(ctx):
    """Valide le contrat d'entrée (transactions_raw_v1.yaml) sur raw.transactions."""
    jour = _jour_cible(ctx)
    with closing(get_connection()) as conn:
        try:
            res = staging.validate_raw_day(conn, jour)
        except ContractViolation as exc:
            raise NonRetryableError(str(exc)) from exc
    ctx.log.info("Contrat d'entrée OK pour %s : %s", jour, res)
    return res


@dag.task(after=[validate_input_contract], retries=1, retry_delay=DELAI, backoff=True, timeout=600)
def clean_and_stage(ctx):
    """Nettoie les données (ETL pandas) et recharge staging en transaction (idempotent)."""
    jour = _jour_cible(ctx)
    with closing(get_connection()) as conn:
        try:
            res = staging.load_staging_for_day(conn, jour)
        except ContractViolation as exc:
            raise NonRetryableError(str(exc)) from exc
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
    return res


@dag.task(after=[clean_and_stage], retries=1, retry_delay=DELAI, backoff=True, timeout=300)
def validate_output_contract(ctx):
    """Valide le contrat de sortie (transactions_clean_v1.yaml) sur staging.transactions_clean."""
    res = ctx.xcom("clean_and_stage")
    jour = res["jour"]
    if res["clean"] == 0:
        ctx.log.info("Aucune ligne valide dans staging pour %s : validation de sortie ignorée.", jour)
        return res
    with closing(get_connection()) as conn:
        try:
            nb = staging.validate_staging_day(conn, jour)
        except ContractViolation as exc:
            raise NonRetryableError(str(exc)) from exc
    ctx.log.info("Contrat de sortie OK pour %s (%d lignes valides)", jour, nb)
    return res


@dag.task(after=[validate_output_contract])
def reconcile_counts(ctx):
    """Vérifie l'invariant valides + rejetées = brutes pour le jour traité."""
    res = ctx.xcom("validate_output_contract")
    if res["clean"] + res["rejected"] != res["raw"]:
        raise NonRetryableError(
            f"Écart de réconciliation pour {res['jour']} : "
            f"{res['clean']} + {res['rejected']} != {res['raw']}"
        )
    ctx.log.info(
        "Réconciliation OK pour %s : %d brutes = %d valides + %d rejetées",
        res["jour"], res["raw"], res["clean"], res["rejected"],
    )
    return res


@dag.task(after=[reconcile_counts], retries=1, retry_delay=DELAI, backoff=True, timeout=300)
def upsert_dimensions(ctx):
    """Met à jour mart.dim_products et mart.dim_customers par UPSERT depuis raw."""
    jour = _jour_cible(ctx)
    with closing(get_connection()) as conn:
        res = mart.upsert_dimensions(conn)
        record_run(
            conn,
            "retail_transformation",
            "upsert_dimensions",
            jour,
            "SUCCESS",
            rows_out=res["dim_products"] + res["dim_customers"],
            message=f"products={res['dim_products']}, customers={res['dim_customers']}",
        )
    ctx.log.info("Dimensions UPSERT OK : %s", res)
    return res


@dag.task(after=[reconcile_counts], retries=1, retry_delay=DELAI, backoff=True, timeout=600)
def build_fact_sales(ctx):
    """Alimente mart.fact_sales (ELT SQL) pour le jour traité."""
    jour = _jour_cible(ctx)
    with closing(get_connection()) as conn:
        nb = mart.build_fact_sales_for_day(conn, jour)
        record_run(conn, "retail_transformation", "build_fact_sales", jour, "SUCCESS", rows_out=nb)
    ctx.log.info("mart.fact_sales OK pour %s (%d lignes)", jour, nb)
    return nb


@dag.task(after=[build_fact_sales, upsert_dimensions], retries=1, retry_delay=DELAI, backoff=True, timeout=600)
def build_aggregates(ctx):
    """Reconstruit les agrégats mart (ELT SQL) et produit le bilan qualité."""
    jour = _jour_cible(ctx)
    with closing(get_connection()) as conn:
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
    ctx.log.info("Agrégats mart OK pour %s | Bilan qualité : %s", jour, bilan)
    return bilan


@dag.task(after=[build_aggregates, no_data_today], trigger_rule="none_failed")
def transformation_terminee(ctx):
    jour = _jour_cible(ctx)
    ctx.log.info("Transformation terminée pour le %s.", jour)
    return jour
