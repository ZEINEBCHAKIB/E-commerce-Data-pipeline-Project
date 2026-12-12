"""
cleaning.py : règles métier de nettoyage et de classification des transactions.

Fonctions pures sans accès à la base de données, testables unitairement.
Ordre d'évaluation des rejets (une ligne reçoit au plus un motif) :
  1. Échec de type / nullité interdite -> contrat_<colonne>
  2. Facture préfixe 'A' -> ajustement_comptable
  3. Format de facture invalide (hors ^\\d{6}$ et ^C\\d{6}$) -> format_facture_invalide
  4. UnitPrice <= 0 -> prix_invalide
  5. Quantity <= 0 hors facture C... -> ajustement_stock
  6. Sinon : classée en frais_ou_ajustement, annulation ou vente.
"""
from __future__ import annotations

import re
from typing import Any

import pandas as pd

from validation.contract import _est_vide

SPECIAL_CODES = frozenset({
    "POST",
    "DOT",
    "M",
    "C2",
    "D",
    "S",
    "BANK CHARGES",
    "ADJUST",
    "ADJUST2",
    "AMAZONFEE",
    "CRUK",
    "TEST001",
    "TEST002",
    "B",
})

FACTURE_VALIDE_RE = re.compile(r"^(C)?\d{6}$")

CLEAN_COLUMNS = [
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_date",
    "unit_price",
    "customer_id",
    "country",
    "type_ligne",
    "line_amount",
]

RAW_COLUMNS = [
    "InvoiceNo",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "UnitPrice",
    "CustomerID",
    "Country",
]


def _parse_int(val: Any, nullable: bool = False) -> tuple[bool, int | None]:
    if _est_vide(val):
        return (True, None) if nullable else (False, None)
    if isinstance(val, bool):
        return False, None
    try:
        if isinstance(val, int):
            return True, int(val)
        if isinstance(val, float):
            return (True, int(val)) if val.is_integer() else (False, None)
        txt = str(val).strip()
        if re.fullmatch(r"[+-]?\d+", txt):
            return True, int(txt)
        if re.fullmatch(r"[+-]?\d+\.0+", txt):
            return True, int(float(txt))
        return False, None
    except (ValueError, TypeError):
        return False, None


def _parse_float(val: Any) -> tuple[bool, float | None]:
    if _est_vide(val) or isinstance(val, bool):
        return False, None
    try:
        f = float(str(val).strip()) if isinstance(val, str) else float(val)
        if pd.isna(f):
            return False, None
        return True, f
    except (ValueError, TypeError):
        return False, None


def _parse_datetime(val: Any) -> tuple[bool, pd.Timestamp | None]:
    if _est_vide(val):
        return False, None
    try:
        ts = pd.to_datetime(val, errors="raise")
        if pd.isna(ts):
            return False, None
        return True, ts
    except (ValueError, TypeError):
        return False, None


def classify_and_clean(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Applique les règles de qualité et de classification à un DataFrame brut.

    Retourne (clean_df, rejected_df).
    Invariant garanti : len(clean_df) + len(rejected_df) == len(df).
    """
    clean_rows: list[dict[str, Any]] = []
    rejected_rows: list[dict[str, Any]] = []

    for row in df[RAW_COLUMNS].to_dict("records"):
        # 1. Garde-fous de nullité/type (si appelé directement sans validate_dataframe)
        if _est_vide(row["InvoiceNo"]):
            rejected_rows.append({**row, "motif_rejet": "contrat_InvoiceNo"})
            continue
        if _est_vide(row["StockCode"]):
            rejected_rows.append({**row, "motif_rejet": "contrat_StockCode"})
            continue
        ok_qty, qty = _parse_int(row["Quantity"], nullable=False)
        if not ok_qty or qty is None:
            rejected_rows.append({**row, "motif_rejet": "contrat_Quantity"})
            continue
        ok_dt, inv_date = _parse_datetime(row["InvoiceDate"])
        if not ok_dt or inv_date is None:
            rejected_rows.append({**row, "motif_rejet": "contrat_InvoiceDate"})
            continue
        ok_price, unit_price = _parse_float(row["UnitPrice"])
        if not ok_price or unit_price is None:
            rejected_rows.append({**row, "motif_rejet": "contrat_UnitPrice"})
            continue
        ok_cust, customer_id = _parse_int(row["CustomerID"], nullable=True)
        if not ok_cust:
            rejected_rows.append({**row, "motif_rejet": "contrat_CustomerID"})
            continue
        if _est_vide(row["Country"]):
            rejected_rows.append({**row, "motif_rejet": "contrat_Country"})
            continue

        invoice_no = str(row["InvoiceNo"]).strip()
        stock_code = str(row["StockCode"]).strip()
        country = str(row["Country"]).strip()
        if country == "EIRE":
            country = "Ireland"

        # 2. Facture préfixe A : ajustement comptable
        if invoice_no.startswith("A"):
            rejected_rows.append({**row, "motif_rejet": "ajustement_comptable"})
            continue

        # 3. Format de facture invalide
        if not FACTURE_VALIDE_RE.match(invoice_no):
            rejected_rows.append({**row, "motif_rejet": "format_facture_invalide"})
            continue

        # 4. Prix <= 0 (après arrondi à 2 décimales pour rester cohérent avec NUMERIC(12, 2) et le contrat clean)
        unit_price_rounded = round(unit_price, 2)
        if unit_price_rounded <= 0:
            rejected_rows.append({**row, "motif_rejet": "prix_invalide"})
            continue

        # 5. Quantité <= 0 hors annulation
        is_cancel = invoice_no.startswith("C")
        if qty <= 0 and not is_cancel:
            rejected_rows.append({**row, "motif_rejet": "ajustement_stock"})
            continue

        # 6. Classification des lignes valides
        if _est_vide(row["Description"]):
            description = "INCONNU"
        else:
            description = str(row["Description"]).strip() or "INCONNU"

        if stock_code.upper() in SPECIAL_CODES:
            type_ligne = "frais_ou_ajustement"
        elif is_cancel:
            type_ligne = "annulation"
        else:
            type_ligne = "vente"

        line_amount = round(qty * unit_price_rounded, 2)

        clean_rows.append({
            "invoice_no": invoice_no,
            "stock_code": stock_code,
            "description": description,
            "quantity": qty,
            "invoice_date": inv_date,
            "unit_price": unit_price_rounded,
            "customer_id": customer_id,
            "country": country,
            "type_ligne": type_ligne,
            "line_amount": line_amount,
        })

    if clean_rows:
        clean_df = pd.DataFrame(clean_rows, columns=CLEAN_COLUMNS)
        clean_df["customer_id"] = clean_df["customer_id"].astype("Int64")
    else:
        clean_df = pd.DataFrame(columns=CLEAN_COLUMNS)
        clean_df["customer_id"] = clean_df["customer_id"].astype("Int64")

    if rejected_rows:
        rejected_df = pd.DataFrame(rejected_rows, columns=RAW_COLUMNS + ["motif_rejet"])
    else:
        rejected_df = pd.DataFrame(columns=RAW_COLUMNS + ["motif_rejet"])

    return clean_df, rejected_df
