"""
DAG de streaming simulé par micro-lots (étape 11).

Consomme un fichier CSV de transactions de manière incrémentale grâce au
checkpoint `audit.stream_checkpoint` et met à jour `mart.stream_sales_window`.
"""
import os
from contextlib import closing

from audit.failure import tracer_echec
from audit.logger import record_run
from db import get_connection
from ingestion.loaders import INCOMING_DIR
from orchestrator import DAG, NonRetryableError
from streaming.processor import process_micro_batch

DELAI = float(os.environ.get("PIPELINE_RETRY_DELAY", "5"))

dag = DAG(
    "retail_streaming",
    start_date="2009-12-01",
    params={
        "source_file": "transactions_2009-12-01.csv",
        "stream_name": "retail_orders_stream",
        "batch_size": 500,
        "window_minutes": 15,
    },
    on_failure=tracer_echec,
)


@dag.task(retries=1, retry_delay=DELAI, backoff=True, timeout=180)
def consume_micro_batch(ctx):
    """Lit le micro-lot suivant depuis l'offset stocké et agrège par fenêtre temporelle."""
    source_file = str(ctx.params.get("source_file") or "transactions_2009-12-01.csv").strip()
    stream_name = str(ctx.params.get("stream_name") or "retail_orders_stream").strip()
    try:
        batch_size = int(ctx.params.get("batch_size") or 500)
        window_minutes = int(ctx.params.get("window_minutes") or 15)
    except (TypeError, ValueError) as exc:
        raise NonRetryableError(f"Paramètre numérique invalide : {exc}") from exc

    if batch_size <= 0 or window_minutes <= 0:
        raise NonRetryableError(
            f"batch_size ({batch_size}) et window_minutes ({window_minutes}) doivent être > 0"
        )

    source_path = INCOMING_DIR / source_file
    if not source_path.exists():
        raise NonRetryableError(f"Source streaming introuvable : {source_path}")

    with closing(get_connection()) as conn:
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
            logical_date=ctx.run_date,
            status="SUCCESS",
            rows_in=res["rows_read"],
            rows_out=res["valid_sales"],
            message=(
                f"offset={res['offset_before']}->{res['offset_after']}, "
                f"windows={res['windows_updated']}"
            ),
        )
    ctx.log.info(
        "Micro-lot %s : %d lues, %d ventes valides (offset %d -> %d)",
        stream_name,
        res["rows_read"],
        res["valid_sales"],
        res["offset_before"],
        res["offset_after"],
    )
    return res
