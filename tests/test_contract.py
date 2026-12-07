"""Tests unitaires et d'intégration pour les Data Contracts (étape 7)."""
from pathlib import Path
import os

import pandas as pd
import pytest

from ingestion.loaders import _transaction
from validation.contract import ContractViolation, load_contract, validate_dataframe
from transformations.staging import load_staging_for_day, validate_staging_day

CONTRACTS_DIR = Path(__file__).resolve().parents[1] / "config" / "contracts"


def _df_valide() -> pd.DataFrame:
    return pd.DataFrame([
        {
            "InvoiceNo": "489434",
            "StockCode": "85048",
            "Description": "GLASS BALL",
            "Quantity": "12",
            "InvoiceDate": "2009-12-01 07:45:00",
            "UnitPrice": "6.95",
            "CustomerID": "13085",
            "Country": "United Kingdom",
        },
        {
            "InvoiceNo": "C489449",
            "StockCode": "22087",
            "Description": "",
            "Quantity": "-12",
            "InvoiceDate": "2009-12-01 10:33:00",
            "UnitPrice": "2.95",
            "CustomerID": "",
            "Country": "EIRE",
        },
    ])


def test_contrat_valide():
    contrat = load_contract(CONTRACTS_DIR / "transactions_raw_v1.yaml")
    valides, rejetes = validate_dataframe(_df_valide(), contrat)
    assert len(valides) == 2
    assert len(rejetes) == 0
    assert valides["Quantity"].tolist() == [12, -12]
    assert pd.isna(valides["CustomerID"].iloc[1])


def test_contrat_colonne_manquante():
    contrat = load_contract(CONTRACTS_DIR / "transactions_raw_v1.yaml")
    df = _df_valide().drop(columns=["UnitPrice"])
    with pytest.raises(ContractViolation, match="colonne\\(s\\) manquante"):
        validate_dataframe(df, contrat)


def test_contrat_type_invalide_sous_seuil():
    contrat = load_contract(CONTRACTS_DIR / "transactions_raw_v1.yaml")
    # 11 lignes : 1 invalide (9.1% <= 10%) -> passe avec 1 rejetée
    lignes = [_df_valide().iloc[0].to_dict() for _ in range(10)]
    bad = _df_valide().iloc[0].to_dict()
    bad["Quantity"] = "pas_un_entier"
    lignes.append(bad)
    valides, rejetes = validate_dataframe(pd.DataFrame(lignes), contrat)
    assert len(valides) == 10
    assert len(rejetes) == 1
    assert rejetes["motif_rejet"].iloc[0] == "contrat_Quantity"


def test_contrat_seuil_rejet_depasse():
    contrat = load_contract(CONTRACTS_DIR / "transactions_raw_v1.yaml")
    df = _df_valide()
    df.loc[0, "Quantity"] = "abc"  # 1/2 = 50% > 10%
    with pytest.raises(ContractViolation, match="taux de rejet"):
        validate_dataframe(df, contrat)


def test_contrat_min_rows():
    contrat = load_contract(CONTRACTS_DIR / "transactions_raw_v1.yaml")
    df = _df_valide().iloc[0:0]
    with pytest.raises(ContractViolation, match="minimum attendu"):
        validate_dataframe(df, contrat)


def _get_warehouse_conn():
    """Ouvre une connexion à retail_dw si PostgreSQL est accessible (sinon skip)."""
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
        # Essai sur localhost:5433 (depuis l'hôte WSL/Windows)
        dsn_local = "postgresql://retail:retail@localhost:5433/retail_dw"
        try:
            if psycopg is not None:
                return psycopg.connect(dsn_local)
            import psycopg2
            return psycopg2.connect(dsn_local)
        except Exception:
            return None


def test_staging_invariant_et_idempotence_sur_postgres():
    conn = _get_warehouse_conn()
    if conn is None:
        pytest.skip("Base retail_dw non accessible depuis cet environnement")
    jour_test = "1999-01-01"
    try:
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM raw.transactions WHERE file_date = %s", (jour_test,))
                cur.execute("""
                    INSERT INTO raw.transactions
                        (invoice_no, stock_code, description, quantity, invoice_date,
                         unit_price, customer_id, country, source_file, file_date)
                    VALUES
                        ('489434', '85048', ' GLASS BALL ', '12', '1999-01-01 09:00:00', '6.95', '13085', 'United Kingdom', 'test.csv', %s),
                        ('C489449', '22087', '', '-2', '1999-01-01 10:00:00', '2.95', '', 'EIRE', 'test.csv', %s),
                        ('489450', '85048', 'DAMAGED', '-5', '1999-01-01 11:00:00', '1.00', '', 'United Kingdom', 'test.csv', %s),
                        ('A506401', 'B', 'Adjust bad debt', '1', '1999-01-01 12:00:00', '-10.00', '', 'United Kingdom', 'test.csv', %s)
                """, (jour_test, jour_test, jour_test, jour_test))

        res1 = load_staging_for_day(conn, jour_test)
        assert res1 == {"jour": jour_test, "raw": 4, "clean": 2, "rejected": 2}
        assert validate_staging_day(conn, jour_test) == 2

        # Relance idempotente : comptages strictement identiques
        res2 = load_staging_for_day(conn, jour_test)
        assert res2 == res1
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM staging.transactions_clean WHERE file_date = %s", (jour_test,))
            assert cur.fetchone()[0] == 2
            cur.execute("SELECT count(*) FROM staging.transactions_rejected WHERE file_date = %s", (jour_test,))
            assert cur.fetchone()[0] == 2
    finally:
        with _transaction(conn):
            with conn.cursor() as cur:
                cur.execute("DELETE FROM staging.transactions_clean WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM staging.transactions_rejected WHERE file_date = %s", (jour_test,))
                cur.execute("DELETE FROM raw.transactions WHERE file_date = %s", (jour_test,))
        conn.close()
