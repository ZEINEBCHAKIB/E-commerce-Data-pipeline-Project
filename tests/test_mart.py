"""Tests unitaires et d'intégration pour les dimensions UPSERT et marts ELT (étape 8)."""
import os
from pathlib import Path

import pytest

from ingestion.loaders import _transaction
from transformations.mart import (
    SQL_ELT_DIR,
    _split_sql_statements,
    build_aggregates_for_day,
    build_fact_sales_for_day,
    build_marts_for_day,
    upsert_dimensions,
)
from transformations.staging import load_staging_for_day


def _get_warehouse_conn():
    """Ouvre une connexion à retail_dw si PostgreSQL est accessible (sinon None)."""
    try:
        import psycopg
    except ImportError:
        psycopg = None
    dsn = os.environ.get("WAREHOUSE_DSN", "postgresql://retail:retail@warehouse:5432/retail_dw")
    try:
        if psycopg is not None:
            return psycopg.connect(dsn)
        import psycopg2
        return psycopg2.connect(dsn)
    except Exception:
        dsn_local = "postgresql://retail:retail@localhost:5433/retail_dw"
        try:
            if psycopg is not None:
                return psycopg.connect(dsn_local)
            import psycopg2
            return psycopg2.connect(dsn_local)
        except Exception:
            return None


def test_split_sql_statements_comments_and_quotes():
    sql = """
    -- Commentaire avec ; point-virgule
    SELECT 'a;b' AS txt, 'it''s;ok' AS esc;
    -- Autre commentaire
    DELETE FROM t WHERE x = 1;
    """
    stmts = _split_sql_statements(sql)
    assert len(stmts) == 2
    assert stmts[0] == "SELECT 'a;b' AS txt, 'it''s;ok' AS esc"
    assert stmts[1] == "DELETE FROM t WHERE x = 1"


def test_split_sql_elt_files():
    fact_stmts = _split_sql_statements((SQL_ELT_DIR / "01_fact_sales.sql").read_text(encoding="utf-8"))
    agg_stmts = _split_sql_statements((SQL_ELT_DIR / "02_aggregates.sql").read_text(encoding="utf-8"))
    assert len(fact_stmts) == 2
    assert len(agg_stmts) == 8


def test_upsert_dimensions_et_idempotence_sur_postgres():
    conn = _get_warehouse_conn()
    if conn is None:
        pytest.skip("Base retail_dw non accessible depuis cet environnement")
    test_code = "TEST_ST8_P1"
    test_cust = 9999001
    try:
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM raw.catalogue_produits WHERE stock_code = %s", (test_code,))
                cur.execute("DELETE FROM raw.crm_customers WHERE customer_id = %s", (test_cust,))
                cur.execute("DELETE FROM mart.dim_products WHERE stock_code = %s", (test_code,))
                cur.execute("DELETE FROM mart.dim_customers WHERE customer_id = %s", (test_cust,))
                cur.execute(
                    """
                    INSERT INTO raw.catalogue_produits (stock_code, description, list_price_gbp, source_file)
                    VALUES (%s, 'PRODUIT TEST V1', '10.00', 'test_v1.txt')
                    """,
                    (test_code,),
                )
                cur.execute(
                    """
                    INSERT INTO raw.crm_customers (customer_id, country, signup_date, segment)
                    VALUES (%s, 'EIRE', '2010-01-01', 'Regular')
                    """,
                    (test_cust,),
                )

        upsert_dimensions(conn)

        with conn.cursor() as cur:
            cur.execute(
                "SELECT description, list_price_gbp::float, updated_at FROM mart.dim_products WHERE stock_code = %s",
                (test_code,),
            )
            prod_row = cur.fetchone()
            assert prod_row is not None
            assert prod_row[0] == "PRODUIT TEST V1"
            assert prod_row[1] == 10.0
            prod_ts = prod_row[2]

            cur.execute(
                "SELECT country, segment, updated_at FROM mart.dim_customers WHERE customer_id = %s",
                (test_cust,),
            )
            cust_row = cur.fetchone()
            assert cust_row is not None
            assert cust_row[0] == "Ireland"
            assert cust_row[1] == "Regular"
            cust_ts = cust_row[2]

        # Rejeu sans changement : 0 ligne modifiée, updated_at inchangé
        res_noop = upsert_dimensions(conn)
        assert res_noop == {"dim_products": 0, "dim_customers": 0}
        with conn.cursor() as cur:
            cur.execute("SELECT updated_at FROM mart.dim_products WHERE stock_code = %s", (test_code,))
            assert cur.fetchone()[0] == prod_ts
            cur.execute("SELECT updated_at FROM mart.dim_customers WHERE customer_id = %s", (test_cust,))
            assert cur.fetchone()[0] == cust_ts

        # Simulation de mise à jour v2 / CRM
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO raw.catalogue_produits (stock_code, description, list_price_gbp, source_file)
                    VALUES (%s, 'PRODUIT TEST V2', '12.50', 'test_v2.txt')
                    """,
                    (test_code,),
                )
                cur.execute(
                    "UPDATE raw.crm_customers SET segment = 'Premium' WHERE customer_id = %s",
                    (test_cust,),
                )

        res_upd = upsert_dimensions(conn)
        assert res_upd == {"dim_products": 1, "dim_customers": 1}
        with conn.cursor() as cur:
            cur.execute(
                "SELECT description, list_price_gbp::float FROM mart.dim_products WHERE stock_code = %s",
                (test_code,),
            )
            assert cur.fetchone() == ("PRODUIT TEST V2", 12.5)
            cur.execute("SELECT segment FROM mart.dim_customers WHERE customer_id = %s", (test_cust,))
            assert cur.fetchone()[0] == "Premium"
    finally:
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM mart.dim_products WHERE stock_code = %s", (test_code,))
                cur.execute("DELETE FROM mart.dim_customers WHERE customer_id = %s", (test_cust,))
                cur.execute("DELETE FROM raw.catalogue_produits WHERE stock_code = %s", (test_code,))
                cur.execute("DELETE FROM raw.crm_customers WHERE customer_id = %s", (test_cust,))
        conn.close()


def test_elt_marts_et_idempotence_sur_postgres():
    conn = _get_warehouse_conn()
    if conn is None:
        pytest.skip("Base retail_dw non accessible depuis cet environnement")
    jour_test = "1999-01-02"
    mois_test = "1999-01-01"
    try:
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM mart.fact_sales WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM mart.daily_sales WHERE sales_date = %s::date", (jour_test,))
                cur.execute("DELETE FROM mart.monthly_sales_country WHERE sales_month = %s::date", (mois_test,))
                cur.execute("DELETE FROM mart.returns_summary WHERE return_month = %s::date", (mois_test,))
                cur.execute("DELETE FROM staging.transactions_clean WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM staging.transactions_rejected WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM raw.transactions WHERE file_date = %s", (jour_test,))
                cur.execute(
                    "DELETE FROM raw.exchange_rates WHERE requested_date = %s AND base_currency = 'GBP'",
                    (jour_test,),
                )
                cur.execute(
                    """
                    INSERT INTO raw.exchange_rates (requested_date, rate_date, base_currency, target_currency, rate)
                    VALUES (%s, %s, 'GBP', 'EUR', 1.10), (%s, %s, 'GBP', 'USD', 1.25)
                    """,
                    (jour_test, jour_test, jour_test, jour_test),
                )
                cur.execute(
                    """
                    INSERT INTO raw.transactions
                        (invoice_no, stock_code, description, quantity, invoice_date,
                         unit_price, customer_id, country, source_file, file_date)
                    VALUES
                        ('490001', '85048', 'GLASS BALL', '10', '1999-01-02 09:00:00', '2.00', '13085', 'United Kingdom', 'test.csv', %s),
                        ('490002', '22087', 'PAPER CHAIN', '5', '1999-01-02 10:00:00', '4.00', '13086', 'EIRE', 'test.csv', %s),
                        ('C490003', '85048', 'GLASS BALL', '-2', '1999-01-02 11:00:00', '2.00', '13085', 'United Kingdom', 'test.csv', %s),
                        ('490004', 'POST', 'POSTAGE', '1', '1999-01-02 12:00:00', '15.00', '', 'United Kingdom', 'test.csv', %s)
                    """,
                    (jour_test, jour_test, jour_test, jour_test),
                )

        load_staging_for_day(conn, jour_test)
        nb_fact = build_fact_sales_for_day(conn, jour_test)
        assert nb_fact == 2  # uniquement les 2 lignes 'vente'
        build_aggregates_for_day(conn, jour_test)

        # Relance idempotente
        res_rejeu = build_marts_for_day(conn, jour_test)
        assert res_rejeu == {"jour": jour_test, "fact_sales": 2}

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT nb_invoices, nb_lines, quantity, revenue_gbp::float,
                       revenue_eur::float, revenue_usd::float
                FROM mart.daily_sales WHERE sales_date = %s::date
                """,
                (jour_test,),
            )
            daily = cur.fetchone()
            assert daily == (2, 2, 15, 40.0, 44.0, 50.0)

            cur.execute(
                """
                SELECT country, revenue_gbp::float
                FROM mart.monthly_sales_country
                WHERE sales_month = %s::date
                ORDER BY country
                """,
                (mois_test,),
            )
            assert cur.fetchall() == [("Ireland", 20.0), ("United Kingdom", 20.0)]

            cur.execute(
                """
                SELECT nb_return_lines, returned_amount_gbp::float, return_rate::float
                FROM mart.returns_summary WHERE return_month = %s::date
                """,
                (mois_test,),
            )
            assert cur.fetchone() == (1, 4.0, 0.1)

            cur.execute("SELECT count(*) FROM mart.top_products WHERE stock_code IN ('85048', '22087')")
            assert cur.fetchone()[0] == 2
    finally:
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM mart.fact_sales WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM mart.daily_sales WHERE sales_date = %s::date", (jour_test,))
                cur.execute("DELETE FROM mart.monthly_sales_country WHERE sales_month = %s::date", (mois_test,))
                cur.execute("DELETE FROM mart.returns_summary WHERE return_month = %s::date", (mois_test,))
                cur.execute("SELECT EXISTS (SELECT 1 FROM mart.fact_sales)")
                has_facts = cur.fetchone()[0]
                if not has_facts:
                    cur.execute("TRUNCATE mart.top_products")
                else:
                    cur.execute("SELECT MIN(file_date)::text FROM mart.fact_sales")
                    jour_existant = cur.fetchone()[0]
        if has_facts:
            build_aggregates_for_day(conn, jour_existant)
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM staging.transactions_clean WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM staging.transactions_rejected WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM raw.transactions WHERE file_date = %s", (jour_test,))
                cur.execute(
                    "DELETE FROM raw.exchange_rates WHERE requested_date = %s AND base_currency = 'GBP'",
                    (jour_test,),
                )
        conn.close()
