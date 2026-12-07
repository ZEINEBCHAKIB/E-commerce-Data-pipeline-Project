"""Tests unitaires et d'intégration pour l'audit et la qualité (étape 9)."""
import os
from datetime import date, datetime

import pytest

from audit.logger import _normalize_date, build_quality_report, get_recent_runs, record_run
from ingestion.loaders import _transaction
from transformations.staging import load_staging_for_day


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


def test_normalize_date():
    assert _normalize_date(None) is None
    assert _normalize_date("") is None
    assert _normalize_date("2009-12-01") == date(2009, 12, 1)
    assert _normalize_date("2009-12-01T10:20:30+00:00") == date(2009, 12, 1)
    assert _normalize_date(datetime(2009, 12, 1, 8, 30)) == date(2009, 12, 1)
    assert _normalize_date(date(2009, 12, 1)) == date(2009, 12, 1)


def test_record_run_et_quality_report_sur_postgres():
    conn = _get_warehouse_conn()
    if conn is None:
        pytest.skip("Base retail_dw non accessible depuis cet environnement")
    jour_test = "1999-01-03"
    run_id = None
    try:
        run_id = record_run(
            conn,
            dag_id="test_audit_dag",
            task_id="test_audit_task",
            logical_date=jour_test,
            status="SUCCESS",
            rows_in=10,
            rows_out=8,
            message="ok",
        )
        assert isinstance(run_id, int)
        recent = get_recent_runs(conn, dag_id="test_audit_dag", limit=5)
        assert len(recent) >= 1
        assert recent[0]["run_id"] == run_id
        assert recent[0]["status"] == "SUCCESS"
        assert recent[0]["rows_in"] == 10
        assert recent[0]["rows_out"] == 8

        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM staging.transactions_clean WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM staging.transactions_rejected WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM raw.transactions WHERE file_date = %s", (jour_test,))
                cur.execute(
                    """
                    INSERT INTO raw.transactions
                        (invoice_no, stock_code, description, quantity, invoice_date,
                         unit_price, customer_id, country, source_file, file_date)
                    VALUES
                        ('490010', '85048', 'GLASS BALL', '4', '1999-01-03 09:00:00', '2.50', '13085', 'United Kingdom', 'test.csv', %s),
                        ('A506401', 'B', 'Bad debt', '1', '1999-01-03 09:05:00', '-10.00', '', 'United Kingdom', 'test.csv', %s)
                    """,
                    (jour_test, jour_test),
                )

        load_staging_for_day(conn, jour_test)
        report = build_quality_report(conn, jour_test)
        assert report["raw"] == 2
        assert report["clean"] == 1
        assert report["rejected"] == 1
        assert report["reconciled"] is True
        assert report["reject_rate"] == 0.5
        assert report["rejection_reasons"] == {"ajustement_comptable": 1}
    finally:
        with _transaction(conn):
            with conn.cursor() as cur:
                if run_id is not None:
                    cur.execute("DELETE FROM audit.pipeline_runs WHERE run_id = %s", (run_id,))
                cur.execute("DELETE FROM staging.transactions_clean WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM staging.transactions_rejected WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM raw.transactions WHERE file_date = %s", (jour_test,))
        conn.close()
