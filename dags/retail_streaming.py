"""
DAG de streaming simulé par micro-lots (étape 11).

Consomme un fichier CSV de transactions de manière incrémentale grâce au
checkpoint `audit.stream_checkpoint` et met à jour `mart.stream_sales_window`.
"""
import logging
from contextlib import closing
from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task

from audit.logger import airflow_failure_callback, record_run
from ingestion.loaders import INCOMING_DIR
from streaming.processor import process_micro_batch

log = logging.getLogger(__name__)

default_args = {
    "owner": "etudiant",
    "retries": 1,
    "retry_delay": timedelta(seconds=15),
    "execution_timeout": timedelta(minutes=3),
    "on_failure_callback": airflow_failure_callback,
}


def _connexion():
    return PostgresHook(postgres_conn_id="warehouse_db").get_conn()


@dag(
    dag_id="retail_streaming",
    description="Streaming simulé par micro-lots (checkpoint + fenêtres temporelles)",
    schedule=None,
    start_date=datetime(2009, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "source_file": "transactions_2009-12-01.csv",
        "stream_name": "retail_orders_stream",
        "batch_size": 500,
        "window_minutes": 15,
    },
    tags=["retail", "streaming"],
)
def retail_streaming():

    @task
    def consume_micro_batch() -> dict:
        ctx = get_current_context()
        params = ctx["params"]
        source_file = str(params.get("source_file") or "transactions_2009-12-01.csv")
        stream_name = str(params.get("stream_name") or "retail_orders_stream")
        batch_size = int(params.get("batch_size") or 500)
        window_minutes = int(params.get("window_minutes") or 15)

        source_path = INCOMING_DIR / source_file
        with closing(_connexion()) as conn:
            res = process_micro_batch(
                conn,
                source_path=source_path,
                stream_name=stream_name,
                batch_size=batch_size,
                window_minutes=window_minutes,
            )
            record_run(
                conn,
                dag_id="retail_streaming",
                task_id="consume_micro_batch",
                logical_date=ctx.get("logical_date"),
                status="SUCCESS",
                rows_in=res["rows_read"],
                rows_out=res["valid_sales"],
                message=f"offset={res['offset_before']}->{res['offset_after']}, windows={res['windows_updated']}",
            )
        return res

    consume_micro_batch()


retail_streaming()
