"""Trace dans audit.pipeline_runs chaque tâche qui échoue définitivement (remplace le callback Airflow)."""
import logging
from contextlib import closing

from audit.logger import record_run
from db import get_connection

log = logging.getLogger(__name__)


def tracer_echec(info: dict) -> None:
    """Appelée par le moteur : info = {dag_id, run_id, task_id, run_date, error}."""
    try:
        with closing(get_connection()) as conn:
            record_run(conn, info["dag_id"], info["task_id"], info["run_date"],
                       "FAILED", message=(info["error"] or "")[:500])
    except Exception as exc:  # noqa: BLE001 : ne jamais masquer l'échec d'origine
        log.warning("Impossible d'écrire l'échec dans audit.pipeline_runs : %s", exc)
