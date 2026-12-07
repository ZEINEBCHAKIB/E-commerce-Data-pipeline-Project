"""Tests unitaires et d'intégration pour les vues et exports Power BI (étape 12)."""
import os

import pytest

from export.powerbi_export import (
    EXPORT_TABLES,
    POWERBI_VIEWS_SQL,
    apply_powerbi_views,
    export_powerbi_csvs,
)
from transformations.mart import _split_sql_statements


def _get_warehouse_conn():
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


def test_powerbi_views_sql_statements():
    stmts = _split_sql_statements(POWERBI_VIEWS_SQL.read_text(encoding="utf-8"))
    assert len(stmts) == 7


def test_apply_views_and_export_csv_sur_postgres(tmp_path):
    conn = _get_warehouse_conn()
    if conn is None:
        pytest.skip("Base retail_dw non accessible depuis cet environnement")
    try:
        apply_powerbi_views(conn)
        counts = export_powerbi_csvs(conn, output_dir=tmp_path)
        assert len(counts) == len(EXPORT_TABLES)
        for nom in counts:
            assert (tmp_path / nom).exists()
    finally:
        conn.close()
