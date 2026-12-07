"""Utilitaires d'audit et de qualité sur audit.pipeline_runs."""
from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any

from ingestion.loaders import _transaction

log = logging.getLogger(__name__)


def _normalize_date(val: str | date | datetime | None) -> date | None:
    if val is None or val == "":
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    return datetime.strptime(str(val)[:10], "%Y-%m-%d").date()


def record_run(
    conn,
    dag_id: str,
    task_id: str,
    logical_date: str | date | datetime | None,
    status: str,
    rows_in: int | None = None,
    rows_out: int | None = None,
    message: str | None = None,
) -> int:
    """Enregistre une exécution de tâche ou de pipeline dans audit.pipeline_runs."""
    dt = _normalize_date(logical_date)
    with _transaction(conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO audit.pipeline_runs
                    (dag_id, task_id, logical_date, status, rows_in, rows_out, message)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                RETURNING run_id
                """,
                (dag_id, task_id, dt, status, rows_in, rows_out, message),
            )
            run_id = cur.fetchone()[0]
    return int(run_id)


def get_recent_runs(conn, dag_id: str | None = None, limit: int = 20) -> list[dict[str, Any]]:
    """Retourne les dernières entrées de audit.pipeline_runs."""
    with conn.cursor() as cur:
        if dag_id:
            cur.execute(
                """
                SELECT run_id, dag_id, task_id, logical_date, status, rows_in, rows_out, message, logged_at
                FROM audit.pipeline_runs
                WHERE dag_id = %s
                ORDER BY run_id DESC
                LIMIT %s
                """,
                (dag_id, limit),
            )
        else:
            cur.execute(
                """
                SELECT run_id, dag_id, task_id, logical_date, status, rows_in, rows_out, message, logged_at
                FROM audit.pipeline_runs
                ORDER BY run_id DESC
                LIMIT %s
                """,
                (limit,),
            )
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def build_quality_report(conn, jour: str) -> dict[str, Any]:
    """Calcule un bilan qualité (raw vs staging vs mart) pour un jour donné."""
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.transactions WHERE file_date = %s", (jour,))
        nb_raw = int(cur.fetchone()[0])

        cur.execute(
            """
            SELECT type_ligne, count(*)
            FROM staging.transactions_clean
            WHERE file_date = %s
            GROUP BY type_ligne
            """,
            (jour,),
        )
        par_type = {row[0]: int(row[1]) for row in cur.fetchall()}

        cur.execute(
            """
            SELECT motif_rejet, count(*)
            FROM staging.transactions_rejected
            WHERE file_date = %s
            GROUP BY motif_rejet
            ORDER BY count(*) DESC
            """,
            (jour,),
        )
        motifs = {row[0]: int(row[1]) for row in cur.fetchall()}

        cur.execute("SELECT count(*) FROM mart.fact_sales WHERE file_date = %s", (jour,))
        nb_fact = int(cur.fetchone()[0])

    nb_clean = sum(par_type.values())
    nb_rejected = sum(motifs.values())
    reject_rate = round(nb_rejected / nb_raw, 4) if nb_raw > 0 else 0.0

    return {
        "jour": jour,
        "raw": nb_raw,
        "clean": nb_clean,
        "rejected": nb_rejected,
        "reject_rate": reject_rate,
        "reconciled": (nb_clean + nb_rejected == nb_raw),
        "by_type": par_type,
        "rejection_reasons": motifs,
        "fact_sales": nb_fact,
    }


def airflow_failure_callback(context: dict[str, Any]) -> None:
    """Callback Airflow on_failure : trace l'erreur dans audit.pipeline_runs."""
    try:
        from contextlib import closing
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        ti = context.get("task_instance")
        dag_id = getattr(ti, "dag_id", None) or context.get("dag").dag_id
        task_id = getattr(ti, "task_id", "unknown")
        logical_date = context.get("logical_date")
        exc = context.get("exception")
        msg = str(exc)[:500] if exc else "Task failed"

        with closing(PostgresHook(postgres_conn_id="warehouse_db").get_conn()) as conn:
            record_run(
                conn,
                dag_id=dag_id,
                task_id=task_id,
                logical_date=logical_date,
                status="FAILED",
                message=msg,
            )
    except Exception as err:
        log.warning("Impossible d'enregistrer l'échec dans audit.pipeline_runs : %s", err)
