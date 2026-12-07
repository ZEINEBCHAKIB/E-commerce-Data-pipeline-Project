"""
processor.py : simulateur de streaming par micro-lots (étape 11).

Lit un fichier CSV de transactions de manière incrémentale à partir de
l'offset stocké dans `audit.stream_checkpoint`, applique le nettoyage ETL,
agrège les ventes par fenêtre temporelle (tumbling window) et met à jour
`mart.stream_sales_window` + `audit.stream_checkpoint` dans une seule transaction.
"""
from __future__ import annotations

import csv
import itertools
import logging
from pathlib import Path
from typing import Any

import pandas as pd

from ingestion.loaders import _transaction
from transformations.cleaning import RAW_COLUMNS, classify_and_clean

log = logging.getLogger(__name__)

WINDOW_COLUMNS = ["window_start", "window_end", "nb_lines", "revenue_gbp"]


def get_checkpoint(conn, stream_name: str) -> tuple[str | None, int]:
    """Retourne (source_file, last_line_offset) pour un flux donné."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_file, last_line_offset
            FROM audit.stream_checkpoint
            WHERE stream_name = %s
            """,
            (stream_name,),
        )
        row = cur.fetchone()
    if row is None:
        return None, 0
    return row[0], int(row[1])


def read_batch_from_csv(
    source_path: Path,
    offset: int,
    batch_size: int,
) -> tuple[pd.DataFrame, int]:
    """Lit au plus `batch_size` lignes de données à partir de `offset`."""
    if offset < 0:
        raise ValueError(f"Offset invalide : {offset}")
    if batch_size <= 0:
        raise ValueError(f"batch_size doit être > 0, reçu : {batch_size}")
    if not source_path.exists():
        raise FileNotFoundError(f"Source streaming introuvable : {source_path}")

    with open(source_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(itertools.islice(reader, offset, offset + batch_size))

    if not rows:
        return pd.DataFrame(columns=RAW_COLUMNS), offset

    df = pd.DataFrame(rows, columns=RAW_COLUMNS)
    return df, offset + len(rows)


def aggregate_sales_windows(
    df: pd.DataFrame,
    window_minutes: int = 15,
) -> tuple[pd.DataFrame, int]:
    """Nettoie un micro-lot et agrège les ventes par fenêtre de `window_minutes` min.

    Retourne (windows_df, nb_valid_sales).
    """
    if window_minutes <= 0:
        raise ValueError(f"window_minutes doit être > 0, reçu : {window_minutes}")
    if df.empty:
        return pd.DataFrame(columns=WINDOW_COLUMNS), 0

    clean_df, _ = classify_and_clean(df)
    sales = clean_df[clean_df["type_ligne"] == "vente"].copy()
    if sales.empty:
        return pd.DataFrame(columns=WINDOW_COLUMNS), 0

    ts = pd.to_datetime(sales["invoice_date"])
    sales["window_start"] = ts.dt.floor(f"{window_minutes}min")
    sales["window_end"] = sales["window_start"] + pd.Timedelta(minutes=window_minutes)

    windows = (
        sales.groupby(["window_start", "window_end"], as_index=False)
        .agg(
            nb_lines=("line_amount", "count"),
            revenue_gbp=("line_amount", "sum"),
        )
        .sort_values("window_start")
    )
    windows["revenue_gbp"] = windows["revenue_gbp"].round(2)
    return windows[WINDOW_COLUMNS], len(sales)


def process_micro_batch(
    conn,
    source_path: Path,
    stream_name: str = "retail_orders_stream",
    batch_size: int = 500,
    window_minutes: int = 15,
) -> dict[str, Any]:
    """Exécute un micro-lot incrémental et persiste fenêtres + checkpoint atomiquement."""
    prev_file, prev_offset = get_checkpoint(conn, stream_name)
    offset = prev_offset if prev_file == source_path.name else 0

    df_batch, new_offset = read_batch_from_csv(source_path, offset=offset, batch_size=batch_size)
    if df_batch.empty:
        log.info("Stream %s : aucune nouvelle ligne après offset %d (%s)", stream_name, offset, source_path.name)
        return {
            "stream_name": stream_name,
            "source_file": source_path.name,
            "offset_before": offset,
            "offset_after": offset,
            "rows_read": 0,
            "valid_sales": 0,
            "windows_updated": 0,
        }

    windows_df, nb_sales = aggregate_sales_windows(df_batch, window_minutes=window_minutes)
    window_rows = [
        (
            row.window_start.to_pydatetime(),
            row.window_end.to_pydatetime(),
            int(row.nb_lines),
            float(row.revenue_gbp),
        )
        for row in windows_df.itertuples(index=False)
    ]

    with _transaction(conn):
        with conn.cursor() as cur:
            if window_rows:
                cur.executemany(
                    """
                    INSERT INTO mart.stream_sales_window
                        (window_start, window_end, nb_lines, revenue_gbp)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (window_start) DO UPDATE
                       SET window_end  = EXCLUDED.window_end,
                           nb_lines    = mart.stream_sales_window.nb_lines + EXCLUDED.nb_lines,
                           revenue_gbp = mart.stream_sales_window.revenue_gbp + EXCLUDED.revenue_gbp
                    """,
                    window_rows,
                )
            cur.execute(
                """
                INSERT INTO audit.stream_checkpoint
                    (stream_name, source_file, last_line_offset, updated_at)
                VALUES (%s, %s, %s, now())
                ON CONFLICT (stream_name) DO UPDATE
                   SET source_file      = EXCLUDED.source_file,
                       last_line_offset = EXCLUDED.last_line_offset,
                       updated_at       = now()
                """,
                (stream_name, source_path.name, new_offset),
            )

    res = {
        "stream_name": stream_name,
        "source_file": source_path.name,
        "offset_before": offset,
        "offset_after": new_offset,
        "rows_read": len(df_batch),
        "valid_sales": nb_sales,
        "windows_updated": len(window_rows),
    }
    log.info("Micro-lot traité : %s", res)
    return res
