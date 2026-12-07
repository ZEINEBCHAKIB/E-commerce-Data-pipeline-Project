"""Tests unitaires et d'intégration pour le streaming simulé (étape 11)."""
import os
from datetime import datetime

import pandas as pd
import pytest

from ingestion.loaders import _transaction
from streaming.processor import (
    aggregate_sales_windows,
    get_checkpoint,
    process_micro_batch,
    read_batch_from_csv,
)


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


def _write_sample_csv(path):
    df = pd.DataFrame([
        {
            "InvoiceNo": "489434",
            "StockCode": "85048",
            "Description": "GLASS BALL",
            "Quantity": "2",
            "InvoiceDate": "1999-02-01 10:02:00",
            "UnitPrice": "5.00",
            "CustomerID": "13085",
            "Country": "United Kingdom",
        },
        {
            "InvoiceNo": "489435",
            "StockCode": "22087",
            "Description": "PAPER CHAIN",
            "Quantity": "3",
            "InvoiceDate": "1999-02-01 10:10:00",
            "UnitPrice": "4.00",
            "CustomerID": "13085",
            "Country": "United Kingdom",
        },
        {
            "InvoiceNo": "C489436",
            "StockCode": "22087",
            "Description": "PAPER CHAIN",
            "Quantity": "-1",
            "InvoiceDate": "1999-02-01 10:12:00",
            "UnitPrice": "4.00",
            "CustomerID": "13085",
            "Country": "United Kingdom",
        },
        {
            "InvoiceNo": "489437",
            "StockCode": "85048",
            "Description": "GLASS BALL",
            "Quantity": "1",
            "InvoiceDate": "1999-02-01 10:20:00",
            "UnitPrice": "5.00",
            "CustomerID": "13086",
            "Country": "France",
        },
    ])
    df.to_csv(path, index=False)


def test_read_batch_and_aggregate_windows(tmp_path):
    csv_path = tmp_path / "stream.csv"
    _write_sample_csv(csv_path)

    df1, off1 = read_batch_from_csv(csv_path, offset=0, batch_size=2)
    assert len(df1) == 2
    assert off1 == 2

    win1, nb1 = aggregate_sales_windows(df1, window_minutes=15)
    assert nb1 == 2
    assert len(win1) == 1
    assert win1.loc[0, "nb_lines"] == 2
    assert win1.loc[0, "revenue_gbp"] == 22.0

    df2, off2 = read_batch_from_csv(csv_path, offset=off1, batch_size=10)
    assert len(df2) == 2
    assert off2 == 4
    win2, nb2 = aggregate_sales_windows(df2, window_minutes=15)
    assert nb2 == 1  # C489436 est une annulation -> exclue des ventes streaming
    assert win2.loc[0, "window_start"] == pd.Timestamp("1999-02-01 10:15:00")
    assert win2.loc[0, "revenue_gbp"] == 5.0


def test_process_micro_batch_checkpoint_sur_postgres(tmp_path):
    conn = _get_warehouse_conn()
    if conn is None:
        pytest.skip("Base retail_dw non accessible depuis cet environnement")

    csv_path = tmp_path / "stream_test.csv"
    _write_sample_csv(csv_path)
    stream_name = "test_stream_st11"
    w1 = datetime(1999, 2, 1, 10, 0, 0)
    w2 = datetime(1999, 2, 1, 10, 15, 0)
    try:
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM audit.stream_checkpoint WHERE stream_name = %s", (stream_name,))
                cur.execute("DELETE FROM mart.stream_sales_window WHERE window_start IN (%s, %s)", (w1, w2))

        res1 = process_micro_batch(conn, csv_path, stream_name=stream_name, batch_size=2, window_minutes=15)
        assert res1["offset_before"] == 0
        assert res1["offset_after"] == 2
        assert res1["rows_read"] == 2
        assert res1["valid_sales"] == 2

        res2 = process_micro_batch(conn, csv_path, stream_name=stream_name, batch_size=2, window_minutes=15)
        assert res2["offset_before"] == 2
        assert res2["offset_after"] == 4
        assert res2["rows_read"] == 2
        assert res2["valid_sales"] == 1

        # Fin de fichier : aucun nouvel enregistrement traité
        res3 = process_micro_batch(conn, csv_path, stream_name=stream_name, batch_size=2, window_minutes=15)
        assert res3["rows_read"] == 0
        assert res3["offset_after"] == 4

        src, off = get_checkpoint(conn, stream_name)
        assert src == "stream_test.csv"
        assert off == 4

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT window_start, nb_lines, revenue_gbp::float
                FROM mart.stream_sales_window
                WHERE window_start IN (%s, %s)
                ORDER BY window_start
                """,
                (w1, w2),
            )
            rows = cur.fetchall()
            assert rows == [(w1, 2, 22.0), (w2, 1, 5.0)]
    finally:
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM audit.stream_checkpoint WHERE stream_name = %s", (stream_name,))
                cur.execute("DELETE FROM mart.stream_sales_window WHERE window_start IN (%s, %s)", (w1, w2))
        conn.close()
