"""Tests unitaires des règles de qualité et de nettoyage (section 9, étape 7)."""
import pandas as pd

from transformations.cleaning import classify_and_clean


def _ligne(**overrides) -> dict:
    base = {
        "InvoiceNo": "489434",
        "StockCode": "85048",
        "Description": "  GLASS BALL  ",
        "Quantity": "12",
        "InvoiceDate": "2009-12-01 07:45:00",
        "UnitPrice": "6.95",
        "CustomerID": "13085",
        "Country": "United Kingdom",
    }
    base.update(overrides)
    return base


def test_regles_nettoyage_et_classification():
    lignes = [
        # 0. Vente normale avec espaces à nettoyer
        _ligne(),
        # 1. Description vide -> INCONNU, CustomerID vide -> NULL, EIRE -> Ireland
        _ligne(InvoiceNo="489435", Description="   ", CustomerID="", Country="EIRE"),
        # 2. Annulation (préfixe C)
        _ligne(InvoiceNo="C489449", Quantity="-4", UnitPrice="2.50"),
        # 3. Code spécial majuscule (POST) -> frais_ou_ajustement
        _ligne(InvoiceNo="489436", StockCode="POST", Description="POSTAGE", Quantity="1", UnitPrice="18.0"),
        # 4. Code spécial minuscule ('m') -> frais_ou_ajustement
        _ligne(InvoiceNo="498492", StockCode="m", Description="Manual", Quantity="1", UnitPrice="2.55"),
        # 5. Vrai article à code non standard -> reste 'vente'
        _ligne(InvoiceNo="489437", StockCode="gift_0001_10", Description="Gift voucher", Quantity="1", UnitPrice="10.0"),
        # 6. Doublon interne exact -> conservé
        _ligne(),
        # 7. Rejet : facture préfixe A -> ajustement_comptable
        _ligne(InvoiceNo="A506401", StockCode="B", Description="Adjust bad debt", Quantity="1", UnitPrice="-53594.36"),
        # 8. Rejet : format facture invalide
        _ligne(InvoiceNo="BAD123"),
        # 9. Rejet : UnitPrice <= 0 -> prix_invalide
        _ligne(InvoiceNo="489438", UnitPrice="0.0"),
        # 10. Rejet : UnitPrice arrondi à 0.00 (ex. PADS à 0.001) -> prix_invalide
        _ligne(InvoiceNo="494914", StockCode="PADS", UnitPrice="0.001"),
        # 11. Rejet : Quantity <= 0 hors annulation -> ajustement_stock
        _ligne(InvoiceNo="489439", Quantity="-5", UnitPrice="1.50"),
        # 12. Rejet : type invalide
        _ligne(InvoiceNo="489440", Quantity="abc"),
    ]
    df_raw = pd.DataFrame(lignes)
    clean_df, rejected_df = classify_and_clean(df_raw)

    # Invariant fondamental : clean + rejetées = raw
    assert len(clean_df) + len(rejected_df) == len(df_raw)
    assert len(clean_df) == 7
    assert len(rejected_df) == 6

    # Vérification des transformations sur clean_df
    assert clean_df.loc[0, "description"] == "GLASS BALL"
    assert clean_df.loc[0, "type_ligne"] == "vente"
    assert clean_df.loc[0, "line_amount"] == 83.40

    assert clean_df.loc[1, "description"] == "INCONNU"
    assert pd.isna(clean_df.loc[1, "customer_id"])
    assert clean_df.loc[1, "country"] == "Ireland"

    assert clean_df.loc[2, "type_ligne"] == "annulation"
    assert clean_df.loc[2, "line_amount"] == -10.0

    assert clean_df.loc[3, "type_ligne"] == "frais_ou_ajustement"
    assert clean_df.loc[4, "type_ligne"] == "frais_ou_ajustement"
    assert clean_df.loc[5, "type_ligne"] == "vente"
    assert clean_df.loc[6, "type_ligne"] == "vente"  # doublon interne gardé

    # Vérification des motifs de rejet
    assert rejected_df["motif_rejet"].tolist() == [
        "ajustement_comptable",
        "format_facture_invalide",
        "prix_invalide",
        "prix_invalide",
        "ajustement_stock",
        "contrat_Quantity",
    ]
