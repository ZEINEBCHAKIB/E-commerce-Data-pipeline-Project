"""
mart.py : alimentation de la couche mart (UPSERT dimensions + ELT SQL).

Pour l'étape 8 du pipeline :
  - UPSERT de mart.dim_products depuis raw.catalogue_produits ;
  - UPSERT de mart.dim_customers depuis raw.crm_customers ;
  - exécution idempotente des scripts ELT SQL :
      * sql/elt/01_fact_sales.sql  -> mart.fact_sales
      * sql/elt/02_aggregates.sql  -> mart.daily_sales, mart.monthly_sales_country,
                                      mart.top_products, mart.returns_summary.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from ingestion.loaders import _transaction

log = logging.getLogger(__name__)

SQL_ELT_DIR = Path(__file__).resolve().parents[2] / "sql" / "elt"


def _split_sql_statements(sql_text: str) -> list[str]:
    """Découpe un script SQL en instructions individuelles (compatible psycopg3).

    Ignore les commentaires `-- ...` et les `;` situés dans des chaînes `'...'`.
    """
    statements: list[str] = []
    buf: list[str] = []
    in_single_quote = False
    i = 0
    n = len(sql_text)

    while i < n:
        ch = sql_text[i]
        if in_single_quote:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and sql_text[i + 1] == "'":
                    buf.append(sql_text[i + 1])
                    i += 1
                else:
                    in_single_quote = False
            i += 1
            continue

        if ch == "-" and i + 1 < n and sql_text[i + 1] == "-":
            newline = sql_text.find("\n", i)
            if newline == -1:
                break
            i = newline + 1
            continue

        if ch == "'":
            in_single_quote = True
            buf.append(ch)
            i += 1
            continue

        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf.clear()
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def _execute_sql_file(conn, sql_path: Path, params: dict[str, Any] | None = None) -> int:
    """Exécute toutes les instructions d'un fichier SQL dans une transaction."""
    if not sql_path.exists():
        raise FileNotFoundError(f"Script SQL introuvable : {sql_path}")
    sql_text = sql_path.read_text(encoding="utf-8")
    statements = _split_sql_statements(sql_text)
    if not statements:
        return 0

    last_rowcount = 0
    with _transaction(conn):
        with conn.cursor() as cur:
            for stmt in statements:
                if params and "%(" in stmt:
                    cur.execute(stmt, params)
                else:
                    cur.execute(stmt)
                if cur.rowcount is not None and cur.rowcount >= 0:
                    last_rowcount = cur.rowcount
    return last_rowcount


def upsert_dim_products(conn) -> int:
    """UPSERT de mart.dim_products depuis la version la plus récente de raw.catalogue_produits.

    Ne modifie une ligne existante (et son updated_at) que si la description ou le prix change.
    """
    sql = """
        INSERT INTO mart.dim_products (stock_code, description, list_price_gbp, updated_at)
        SELECT DISTINCT ON (TRIM(stock_code))
            TRIM(stock_code) AS stock_code,
            COALESCE(NULLIF(TRIM(description), ''), 'INCONNU') AS description,
            NULLIF(TRIM(list_price_gbp), '')::NUMERIC(10, 2) AS list_price_gbp,
            now()
        FROM raw.catalogue_produits
        WHERE NULLIF(TRIM(stock_code), '') IS NOT NULL
        ORDER BY TRIM(stock_code), loaded_at DESC, source_file DESC
        ON CONFLICT (stock_code) DO UPDATE
           SET description    = EXCLUDED.description,
               list_price_gbp = EXCLUDED.list_price_gbp,
               updated_at     = now()
         WHERE mart.dim_products.description    IS DISTINCT FROM EXCLUDED.description
            OR mart.dim_products.list_price_gbp IS DISTINCT FROM EXCLUDED.list_price_gbp
    """
    with _transaction(conn):
        with conn.cursor() as cur:
            cur.execute(sql)
            nb = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0
    log.info("UPSERT mart.dim_products : %d ligne(s) insérée(s) ou mise(s) à jour", nb)
    return nb


def upsert_dim_customers(conn) -> int:
    """UPSERT de mart.dim_customers depuis raw.crm_customers.

    Ne modifie une ligne existante (et son updated_at) que si un attribut change.
    """
    sql = """
        INSERT INTO mart.dim_customers (customer_id, country, signup_date, segment, updated_at)
        SELECT DISTINCT ON (customer_id)
            customer_id,
            CASE
                WHEN TRIM(country) = 'EIRE' THEN 'Ireland'
                ELSE NULLIF(TRIM(country), '')
            END AS country,
            signup_date,
            NULLIF(TRIM(segment), '') AS segment,
            now()
        FROM raw.crm_customers
        WHERE customer_id IS NOT NULL
        ORDER BY customer_id, loaded_at DESC
        ON CONFLICT (customer_id) DO UPDATE
           SET country     = EXCLUDED.country,
               signup_date = EXCLUDED.signup_date,
               segment     = EXCLUDED.segment,
               updated_at  = now()
         WHERE mart.dim_customers.country     IS DISTINCT FROM EXCLUDED.country
            OR mart.dim_customers.signup_date IS DISTINCT FROM EXCLUDED.signup_date
            OR mart.dim_customers.segment     IS DISTINCT FROM EXCLUDED.segment
    """
    with _transaction(conn):
        with conn.cursor() as cur:
            cur.execute(sql)
            nb = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0
    log.info("UPSERT mart.dim_customers : %d ligne(s) insérée(s) ou mise(s) à jour", nb)
    return nb


def upsert_dimensions(conn) -> dict[str, int]:
    """Met à jour les dimensions produits et clients par UPSERT."""
    return {
        "dim_products": upsert_dim_products(conn),
        "dim_customers": upsert_dim_customers(conn),
    }


def build_fact_sales_for_day(
    conn,
    jour: str,
    sql_path: Path = SQL_ELT_DIR / "01_fact_sales.sql",
) -> int:
    """Reconstruit mart.fact_sales pour un jour donné via ELT SQL."""
    nb = _execute_sql_file(conn, sql_path, {"jour": jour})
    log.info("ELT mart.fact_sales pour %s : %d ligne(s) insérée(s)", jour, nb)
    return nb


def build_aggregates_for_day(
    conn,
    jour: str,
    sql_path: Path = SQL_ELT_DIR / "02_aggregates.sql",
) -> None:
    """Reconstruit les tables agrégées du mart pour un jour donné via ELT SQL."""
    _execute_sql_file(conn, sql_path, {"jour": jour})
    log.info("ELT agrégats mart reconstruits pour %s", jour)


def build_marts_for_day(conn, jour: str) -> dict[str, Any]:
    """Exécute la chaîne ELT complète (faits + agrégats) pour un jour donné."""
    nb_facts = build_fact_sales_for_day(conn, jour)
    build_aggregates_for_day(conn, jour)
    return {"jour": jour, "fact_sales": nb_facts}
