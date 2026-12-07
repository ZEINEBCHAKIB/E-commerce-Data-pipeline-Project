"""
staging.py : chemin ETL (validation par contrat + nettoyage pandas + chargement staging).

Pour un jour donné :
  1. Lit les lignes brutes dans raw.transactions ;
  2. Valide le contrat d'entrée (transactions_raw_v1.yaml) ;
  3. Nettoie et classe les lignes (cleaning.classify_and_clean) ;
  4. Vérifie le contrat de sortie sur les lignes valides (transactions_clean_v1.yaml) ;
  5. Contrôle l'invariant clean + rejetées = raw ;
  6. Remplace le jour dans staging.transactions_clean et staging.transactions_rejected
     en une seule transaction (idempotence).
"""
from __future__ import annotations

import io
import logging
from pathlib import Path

import pandas as pd

from ingestion.loaders import _copy_csv, _transaction
from transformations.cleaning import RAW_COLUMNS, classify_and_clean
from validation.contract import DEFAULT_CONTRACTS_DIR, load_contract, validate_dataframe

log = logging.getLogger(__name__)

RAW_TO_CONTRACT_COLS = {
    "invoice_no": "InvoiceNo",
    "stock_code": "StockCode",
    "description": "Description",
    "quantity": "Quantity",
    "invoice_date": "InvoiceDate",
    "unit_price": "UnitPrice",
    "customer_id": "CustomerID",
    "country": "Country",
}

DEFAULT_RAW_CONTRACT = DEFAULT_CONTRACTS_DIR / "transactions_raw_v1.yaml"
DEFAULT_CLEAN_CONTRACT = DEFAULT_CONTRACTS_DIR / "transactions_clean_v1.yaml"


def get_days_to_process(conn) -> list[str]:
    """Retourne les jours présents dans raw.transactions mais absents de staging (watermark)."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT r.file_date::text AS jour
            FROM raw.transactions r
            WHERE NOT EXISTS (
                SELECT 1 FROM staging.transactions_clean c WHERE c.file_date = r.file_date
            )
            AND NOT EXISTS (
                SELECT 1 FROM staging.transactions_rejected j WHERE j.file_date = r.file_date
            )
            ORDER BY jour
        """)
        return [row[0] for row in cur.fetchall()]


def _fetch_raw_day(conn, jour: str) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT invoice_no, stock_code, description, quantity,
                   invoice_date, unit_price, customer_id, country
            FROM raw.transactions
            WHERE file_date = %s
        """, (jour,))
        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description]
    df = pd.DataFrame(rows, columns=cols).rename(columns=RAW_TO_CONTRACT_COLS)
    return df


def validate_raw_day(conn, jour: str, contract_path: Path = DEFAULT_RAW_CONTRACT) -> dict:
    """Valide les données brutes d'un jour contre le contrat d'entrée."""
    df_raw = _fetch_raw_day(conn, jour)
    contrat = load_contract(contract_path)
    df_valides, df_rejetes = validate_dataframe(df_raw, contrat)
    return {
        "jour": jour,
        "raw": len(df_raw),
        "contract_valid": len(df_valides),
        "contract_rejected": len(df_rejetes),
    }


def _copy_df(cur, table: str, cols: list[str], df: pd.DataFrame) -> None:
    if df.empty:
        return
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=True, date_format="%Y-%m-%d %H:%M:%S")
    buf.seek(0)
    cols_sql = ", ".join(cols)
    _copy_csv(cur, f"COPY {table} ({cols_sql}) FROM STDIN WITH (FORMAT csv, HEADER true)", buf)


def load_staging_for_day(
    conn,
    jour: str,
    raw_contract_path: Path = DEFAULT_RAW_CONTRACT,
    clean_contract_path: Path = DEFAULT_CLEAN_CONTRACT,
) -> dict:
    """Exécute le pipeline ETL complet (raw -> staging) pour un jour donné."""
    df_raw = _fetch_raw_day(conn, jour)
    raw_contrat = load_contract(raw_contract_path)
    df_contract_ok, df_contract_rej = validate_dataframe(df_raw, raw_contrat)

    clean_df, biz_rej_df = classify_and_clean(df_contract_ok)

    frames_rej = [d for d in (df_contract_rej, biz_rej_df) if not d.empty]
    if frames_rej:
        all_rejected = pd.concat(frames_rej, ignore_index=True)
    else:
        all_rejected = pd.DataFrame(columns=RAW_COLUMNS + ["motif_rejet"])

    if len(clean_df) + len(all_rejected) != len(df_raw):
        raise AssertionError(
            f"Invariant rompu pour {jour} : clean ({len(clean_df)}) + rejetées ({len(all_rejected)}) "
            f"!= raw ({len(df_raw)})"
        )

    if not clean_df.empty:
        clean_contrat = load_contract(clean_contract_path)
        validate_dataframe(clean_df, clean_contrat)

    clean_out = clean_df.copy()
    clean_out["file_date"] = jour

    rej_out = all_rejected.rename(columns={v: k for k, v in RAW_TO_CONTRACT_COLS.items()}).copy()
    rej_out["file_date"] = jour

    clean_cols = [
        "invoice_no", "stock_code", "description", "quantity", "invoice_date",
        "unit_price", "customer_id", "country", "type_ligne", "line_amount", "file_date",
    ]
    rej_cols = [
        "invoice_no", "stock_code", "description", "quantity", "invoice_date",
        "unit_price", "customer_id", "country", "motif_rejet", "file_date",
    ]

    with _transaction(conn):
        with conn.cursor() as cur:
            cur.execute("DELETE FROM staging.transactions_clean WHERE file_date = %s", (jour,))
            cur.execute("DELETE FROM staging.transactions_rejected WHERE file_date = %s", (jour,))
            _copy_df(cur, "staging.transactions_clean", clean_cols, clean_out)
            _copy_df(cur, "staging.transactions_rejected", rej_cols, rej_out)

    log.info(
        "Staging %s : %d brutes -> %d valides, %d rejetées",
        jour, len(df_raw), len(clean_df), len(all_rejected),
    )
    return {
        "jour": jour,
        "raw": len(df_raw),
        "clean": len(clean_df),
        "rejected": len(all_rejected),
    }


def validate_staging_day(conn, jour: str, contract_path: Path = DEFAULT_CLEAN_CONTRACT) -> int:
    """Relit staging.transactions_clean pour ce jour et valide le contrat de sortie."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT invoice_no, stock_code, description, quantity, invoice_date,
                   unit_price, customer_id, country, type_ligne, line_amount
            FROM staging.transactions_clean
            WHERE file_date = %s
        """, (jour,))
        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description]
    df = pd.DataFrame(rows, columns=cols)
    contrat = load_contract(contract_path)
    df_ok, _ = validate_dataframe(df, contrat)
    return len(df_ok)
