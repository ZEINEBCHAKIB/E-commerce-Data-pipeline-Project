"""
powerbi_export.py : création des vues Power BI et export CSV de secours (étape 12).

Power BI Desktop se connecte directement à PostgreSQL (`localhost:5433`, base `retail_dw`,
schéma `mart`). Ce module crée les vues analytiques et permet aussi d'exporter des fichiers
CSV dans `data/processed/powerbi/` pour un import direct hors-ligne.
"""
from __future__ import annotations

import csv
import logging
import os
from contextlib import closing
from pathlib import Path

from ingestion.loaders import DATA_DIR
from transformations.mart import _execute_sql_file

log = logging.getLogger(__name__)

POWERBI_VIEWS_SQL = Path(__file__).resolve().parents[2] / "sql" / "powerbi_views.sql"
POWERBI_EXPORT_DIR = DATA_DIR / "processed" / "powerbi"

EXPORT_TABLES = [
    "mart.v_sales_enriched",
    "mart.v_daily_kpis",
    "mart.v_monthly_country",
    "mart.v_top_products",
    "mart.v_returns_summary",
    "mart.v_data_quality_daily",
    "mart.v_stream_windows",
    "mart.dim_products",
    "mart.dim_customers",
]


def apply_powerbi_views(conn, sql_path: Path = POWERBI_VIEWS_SQL) -> None:
    """Crée ou met à jour les vues analytiques Power BI dans le schéma mart."""
    _execute_sql_file(conn, sql_path)
    log.info("Vues Power BI appliquées depuis %s", sql_path)


def export_powerbi_csvs(conn, output_dir: Path = POWERBI_EXPORT_DIR) -> dict[str, int]:
    """Exporte chaque vue/dimension mart en CSV UTF-8 pour Power BI."""
    output_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    with conn.cursor() as cur:
        for table in EXPORT_TABLES:
            cur.execute(f"SELECT * FROM {table}")
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]
            nom_fichier = f"{table.split('.', 1)[1]}.csv"
            chemin = output_dir / nom_fichier
            with open(chemin, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(cols)
                writer.writerows(rows)
            counts[nom_fichier] = len(rows)
    log.info("Exports Power BI écrits dans %s : %s", output_dir, counts)
    return counts


def _open_connection():
    dsn = os.environ.get("WAREHOUSE_DSN", "postgresql://retail:retail@warehouse:5432/retail_dw")
    try:
        import psycopg
        return psycopg.connect(dsn)
    except ImportError:
        import psycopg2
        return psycopg2.connect(dsn)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    with closing(_open_connection()) as conn:
        apply_powerbi_views(conn)
        counts = export_powerbi_csvs(conn)
    for nom, nb in counts.items():
        print(f"{nom}: {nb} lignes")


if __name__ == "__main__":
    main()
