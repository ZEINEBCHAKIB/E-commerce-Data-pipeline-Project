"""
contract.py : chargement et validation des Data Contracts (YAML).

Un data contract définit le schéma attendu (colonnes, types, nullabilité,
motifs regex, bornes) et des règles globales (min_rows, max_reject_rate)
entre un producteur et un consommateur du pipeline.
"""
from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

log = logging.getLogger(__name__)

DEFAULT_CONTRACTS_DIR = Path(__file__).resolve().parents[2] / "config" / "contracts"


class ContractViolation(Exception):
    """Levée quand un jeu de données viole un Data Contract."""


def load_contract(path: str | Path) -> dict[str, Any]:
    """Charge un fichier de contrat YAML et vérifie sa structure minimale."""
    chemin = Path(path)
    if not chemin.exists():
        raise FileNotFoundError(f"Contrat introuvable : {chemin}")
    with open(chemin, encoding="utf-8") as f:
        contrat = yaml.safe_load(f)
    if not isinstance(contrat, dict) or "columns" not in contrat:
        raise ValueError(f"Format de contrat invalide dans {chemin}")
    return contrat


def _est_vide(val: Any) -> bool:
    if val is None:
        return True
    try:
        if pd.isna(val):
            return True
    except (TypeError, ValueError):
        pass
    if isinstance(val, str) and val.strip() == "":
        return True
    return False


def _verifier_valeur(val: Any, col_spec: dict[str, Any]) -> tuple[bool, Any]:
    """Valide et convertit une valeur selon la spécification d'une colonne."""
    nullable = col_spec.get("nullable", True)
    if _est_vide(val):
        return (True, None) if nullable else (False, val)

    col_type = col_spec["type"]
    converted: Any = val

    if col_type == "string":
        converted = str(val).strip()
        if converted == "" and not nullable:
            return False, val
    elif col_type == "integer":
        if isinstance(val, bool):
            return False, val
        try:
            if isinstance(val, (int,)):
                converted = int(val)
            elif isinstance(val, float):
                if not val.is_integer():
                    return False, val
                converted = int(val)
            else:
                texte = str(val).strip()
                if re.fullmatch(r"[+-]?\d+", texte):
                    converted = int(texte)
                elif re.fullmatch(r"[+-]?\d+\.0+", texte):
                    converted = int(float(texte))
                else:
                    return False, val
        except (ValueError, TypeError):
            return False, val
    elif col_type == "float":
        if isinstance(val, bool):
            return False, val
        try:
            converted = float(str(val).strip()) if isinstance(val, str) else float(val)
            if pd.isna(converted):
                return False, val
        except (ValueError, TypeError):
            return False, val
    elif col_type == "datetime":
        try:
            ts = pd.to_datetime(val, errors="raise")
            if pd.isna(ts):
                return False, val
            converted = ts
        except (ValueError, TypeError):
            return False, val
    else:
        raise ValueError(f"Type de contrat non supporté : {col_type}")

    pattern = col_spec.get("pattern")
    if pattern is not None:
        if not re.match(pattern, str(converted)):
            return False, val

    allowed = col_spec.get("allowed_values")
    if allowed is not None and converted not in allowed:
        return False, val

    if "min" in col_spec and converted < col_spec["min"]:
        return False, val
    if "exclusive_min" in col_spec and converted <= col_spec["exclusive_min"]:
        return False, val

    return True, converted


def validate_dataframe(
    df: pd.DataFrame,
    contract: dict[str, Any],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Valide un DataFrame par rapport à un contrat.

    Retourne (df_valides, df_rejetes_avec_motif).
    Lève ContractViolation si une colonne manque, si len(df) < min_rows,
    ou si le taux de rejet dépasse max_reject_rate.
    """
    nom_contrat = contract.get("contract", "inconnu")
    colonnes_spec = contract["columns"]
    regles = contract.get("rules") or {}

    attendues = [c["name"] for c in colonnes_spec]
    manquantes = [c for c in attendues if c not in df.columns]
    if manquantes:
        raise ContractViolation(
            f"Contrat '{nom_contrat}' violé : colonne(s) manquante(s) : {manquantes}"
        )

    min_rows = int(regles.get("min_rows", 0))
    if len(df) < min_rows:
        raise ContractViolation(
            f"Contrat '{nom_contrat}' violé : {len(df)} ligne(s) reçue(s), minimum attendu = {min_rows}"
        )

    if len(df) == 0:
        rejetes_vide = df.copy()
        rejetes_vide["motif_rejet"] = pd.Series(dtype="object")
        return df.copy(), rejetes_vide

    motifs: list[str | None] = [None] * len(df)
    colonnes_converties: dict[str, list[Any]] = {c["name"]: [] for c in colonnes_spec}

    records = df[attendues].to_dict("records")
    for idx, row in enumerate(records):
        for col_spec in colonnes_spec:
            nom_col = col_spec["name"]
            ok, conv = _verifier_valeur(row[nom_col], col_spec)
            if not ok:
                motifs[idx] = f"contrat_{nom_col}"
                break
            colonnes_converties[nom_col].append(conv)
        else:
            continue
        # Remplir les colonnes restantes avec la valeur brute pour garder la longueur
        for c_rest in colonnes_spec:
            nom_r = c_rest["name"]
            if len(colonnes_converties[nom_r]) <= idx:
                colonnes_converties[nom_r].append(row[nom_r])

    masque_valide = pd.Series([m is None for m in motifs], index=df.index)
    df_valides = df.loc[masque_valide].copy()
    for col_spec in colonnes_spec:
        nom_col = col_spec["name"]
        vals_valides = [v for v, ok in zip(colonnes_converties[nom_col], masque_valide) if ok]
        if col_spec["type"] == "integer" and col_spec.get("nullable", True):
            df_valides[nom_col] = pd.Series(vals_valides, index=df_valides.index, dtype="Int64")
        else:
            df_valides[nom_col] = vals_valides

    df_rejetes = df.loc[~masque_valide].copy()
    df_rejetes["motif_rejet"] = [m for m in motifs if m is not None]

    taux_rejet = len(df_rejetes) / len(df)
    max_reject_rate = float(regles.get("max_reject_rate", 1.0))
    if taux_rejet > max_reject_rate:
        apercu = df_rejetes["motif_rejet"].value_counts().head(5).to_dict()
        raise ContractViolation(
            f"Contrat '{nom_contrat}' violé : taux de rejet {taux_rejet:.2%} "
            f"({len(df_rejetes)}/{len(df)}) > seuil {max_reject_rate:.2%}. Motifs : {apercu}"
        )

    log.info(
        "Contrat '%s' v%s validé : %d valides, %d rejetées (taux %.2f%%)",
        nom_contrat,
        contract.get("version", 1),
        len(df_valides),
        len(df_rejetes),
        taux_rejet * 100,
    )
    return df_valides, df_rejetes
