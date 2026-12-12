"""
backfill.py : retraitement historique idempotent sur une plage de dates (étape 10).

Permet de rejouer un intervalle [start_date, end_date] de façon séquentielle :
  1. Ingestion raw (transactions + taux de change) ;
  2. Nettoyage ETL & validation contrats vers staging ;
  3. UPSERT dimensions (si demandé) + construction ELT des marts ;
  4. Traçabilité dans audit.pipeline_runs.

Usage CLI :
  python -m ingestion.backfill --start 2009-12-01 --end 2009-12-05
"""
from __future__ import annotations

import argparse
import logging
import os
import re
import time
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Any

import requests

from audit.logger import record_run
from ingestion import loaders
from transformations.mart import build_marts_for_day, upsert_dimensions
from transformations.staging import load_staging_for_day

log = logging.getLogger(__name__)

DATE_FILE_RE = re.compile(r"^transactions_(\d{4}-\d{2}-\d{2})\.csv$")


def _load_rates_with_retry(conn, jour: str, max_attempts: int = 4) -> int:
    """Appelle load_exchange_rates avec retries sur erreur réseau transitoire."""
    for attempt in range(1, max_attempts + 1):
        try:
            return loaders.load_exchange_rates(conn, jour)
        except requests.exceptions.RequestException as exc:
            if attempt == max_attempts:
                raise
            delay = 2 ** attempt
            log.warning(
                "Erreur transitoire API taux pour %s (tentative %d/%d) : %s — nouvel essai dans %ds",
                jour, attempt, max_attempts, exc, delay,
            )
            time.sleep(delay)
    return 0


def _validate_iso_date(value: str) -> str:
    datetime.strptime(value, "%Y-%m-%d")
    return value


def list_available_dates(
    start_date: str,
    end_date: str,
    incoming_dir: Path | None = None,
) -> list[str]:
    """Retourne les dates triées disposant d'un CSV dans [start_date, end_date]."""
    _validate_iso_date(start_date)
    _validate_iso_date(end_date)
    if start_date > end_date:
        raise ValueError(f"Plage invalide : {start_date} > {end_date}")

    dossier = incoming_dir or loaders.INCOMING_DIR
    if not dossier.exists():
        return []

    jours: list[str] = []
    for chemin in dossier.glob("transactions_*.csv"):
        m = DATE_FILE_RE.match(chemin.name)
        if m:
            jour = m.group(1)
            if start_date <= jour <= end_date:
                jours.append(jour)
    return sorted(jours)


def backfill_range(
    conn,
    start_date: str,
    end_date: str,
    include_rates: bool = True,
    include_dimensions: bool = True,
    include_marts: bool = True,
    incoming_dir: Path | None = None,
) -> dict[str, Any]:
    """Rejoue le pipeline complet sur toutes les dates disponibles de la plage."""
    jours = list_available_dates(start_date, end_date, incoming_dir=incoming_dir)
    if not jours:
        log.info("Backfill %s..%s : aucun fichier trouvé.", start_date, end_date)
        return {
            "start_date": start_date,
            "end_date": end_date,
            "days_processed": 0,
            "details": [],
        }

    dims: dict[str, int] | None = None
    if include_dimensions and include_marts:
        dims = upsert_dimensions(conn)

    details: list[dict[str, Any]] = []
    for jour in jours:
        try:
            nb_raw = loaders.load_transactions(conn, jour)
            nb_rates = _load_rates_with_retry(conn, jour) if include_rates else 0
            stg = load_staging_for_day(conn, jour)
            mart_res = build_marts_for_day(conn, jour) if include_marts else {"fact_sales": 0}

            rows_out = mart_res["fact_sales"] if include_marts else stg["clean"]
            record_run(
                conn,
                dag_id="backfill_cli",
                task_id="backfill_day",
                logical_date=jour,
                status="SUCCESS",
                rows_in=nb_raw,
                rows_out=rows_out,
                message=f"rates={nb_rates}, clean={stg['clean']}, rejected={stg['rejected']}",
            )
            details.append({
                "jour": jour,
                "raw": nb_raw,
                "rates": nb_rates,
                "clean": stg["clean"],
                "rejected": stg["rejected"],
                "fact_sales": mart_res["fact_sales"],
            })
        except Exception as exc:
            record_run(
                conn,
                dag_id="backfill_cli",
                task_id="backfill_day",
                logical_date=jour,
                status="FAILED",
                message=str(exc)[:500],
            )
            raise

    log.info("Backfill %s..%s terminé : %d jour(s) traité(s)", start_date, end_date, len(details))
    return {
        "start_date": start_date,
        "end_date": end_date,
        "days_processed": len(details),
        "dimensions": dims,
        "details": details,
    }


def _open_connection():
    dsn = os.environ.get("WAREHOUSE_DSN", "postgresql://retail:retail@localhost:5432/retail_dw")
    try:
        import psycopg
        return psycopg.connect(dsn)
    except ImportError:
        import psycopg2
        return psycopg2.connect(dsn)


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill historique du pipeline retail")
    parser.add_argument("--start", required=True, help="Date de début (AAAA-MM-JJ)")
    parser.add_argument("--end", required=True, help="Date de fin (AAAA-MM-JJ)")
    parser.add_argument("--skip-rates", action="store_true", help="Ne pas appeler l'API des taux")
    parser.add_argument("--skip-marts", action="store_true", help="S'arrêter à staging")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    with closing(_open_connection()) as conn:
        res = backfill_range(
            conn,
            start_date=args.start,
            end_date=args.end,
            include_rates=not args.skip_rates,
            include_marts=not args.skip_marts,
        )
    print(f"Backfill terminé : {res['days_processed']} jour(s) ({res['start_date']} -> {res['end_date']})")


if __name__ == "__main__":
    main()
