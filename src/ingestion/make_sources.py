"""
make_sources.py
Génère les sources simulées du pipeline à partir du fichier Online Retail II.

Ce que fait le script :
  1. lit les deux feuilles du fichier Excel et les assemble ;
  2. retire la période commune aux deux feuilles (copie exacte, vérifiée) ;
  3. écrit un fichier CSV par jour dans data/incoming/ ;
  4. écrit le catalogue produits (fichier plat, séparateur |) en deux versions ;
  5. écrit la liste des clients (future table SQL du CRM).

Les fichiers journaliers gardent volontairement les défauts des données
(doublons internes, annulations, prix à 0, espaces en trop...) : c'est le
pipeline qui devra les traiter.

Usage : python make_sources.py [chemin_du_fichier_excel]
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

# Racine du projet : src/ingestion/make_sources.py -> deux niveaux au-dessus de src/
BASE = Path(__file__).resolve().parents[2]
DATA = BASE / "data"
EXCEL = Path(sys.argv[1]) if len(sys.argv) > 1 else DATA / "raw" / "online_retail_II.xlsx"

INCOMING = DATA / "incoming"
CRM_DIR = DATA / "crm"
RAW_DIR = DATA / "raw"

COLONNES = ["InvoiceNo", "StockCode", "Description", "Quantity",
            "InvoiceDate", "UnitPrice", "CustomerID", "Country"]
MOTIF_PRODUIT = r"^\d{5}[A-Za-z]{0,2}$"


def charger_excel(chemin: Path) -> pd.DataFrame:
    """Lit toutes les feuilles et les assemble en un seul tableau."""
    if not chemin.exists():
        sys.exit(f"Fichier introuvable : {chemin}\n"
                 f"Place online_retail_II.xlsx dans {DATA / 'raw'} ou passe son chemin en argument.")
    print(f"Lecture de {chemin.name} (cela peut prendre quelques minutes)...")
    feuilles = pd.read_excel(chemin, sheet_name=None, engine="openpyxl")
    noms = sorted(feuilles)  # 'Year 2009-2010' puis 'Year 2010-2011'
    for nom in noms:
        print(f"  feuille '{nom}' : {len(feuilles[nom]):,} lignes")

    df = pd.concat([feuilles[n].assign(source_sheet=n) for n in noms], ignore_index=True)
    df = df.rename(columns={"Invoice": "InvoiceNo", "Price": "UnitPrice", "Customer ID": "CustomerID"})
    df["InvoiceNo"] = df["InvoiceNo"].astype(str)
    df["StockCode"] = df["StockCode"].astype(str)
    df["CustomerID"] = df["CustomerID"].astype("Int64")  # entier, vide si inconnu
    return df


def retirer_chevauchement(df: pd.DataFrame) -> pd.DataFrame:
    """La feuille 2 recopie la fin de la feuille 1 (vérifié : copie exacte)."""
    noms = sorted(df["source_sheet"].unique())
    s1 = df[df["source_sheet"] == noms[0]]
    s2 = df[df["source_sheet"] == noms[1]]
    fin_feuille1 = s1["InvoiceDate"].max()
    a_retirer = s2[s2["InvoiceDate"] <= fin_feuille1]
    print(f"Chevauchement retiré : {len(a_retirer):,} lignes de la feuille 2 "
          f"(jusqu'au {fin_feuille1})")
    return df.drop(index=a_retirer.index)


def ecrire_fichiers_journaliers(df: pd.DataFrame) -> int:
    """Un CSV par jour : data/incoming/transactions_AAAA-MM-JJ.csv."""
    INCOMING.mkdir(parents=True, exist_ok=True)
    for ancien in INCOMING.glob("transactions_*.csv"):  # rend le script rejouable
        ancien.unlink()

    jours = df["InvoiceDate"].dt.strftime("%Y-%m-%d")
    manifeste, total = [], 0
    for jour, groupe in df.groupby(jours, sort=True):
        groupe[COLONNES].to_csv(INCOMING / f"transactions_{jour}.csv", index=False,
                                date_format="%Y-%m-%d %H:%M:%S")
        manifeste.append((jour, len(groupe)))
        total += len(groupe)

    pd.DataFrame(manifeste, columns=["jour", "nb_lignes"]).to_csv(DATA / "manifest_sources.csv", index=False)
    print(f"{len(manifeste)} fichiers écrits dans {INCOMING} ({total:,} lignes)")
    return total


def ecrire_catalogue(df: pd.DataFrame) -> None:
    """Catalogue produits en fichier plat (|) : v1, puis v2 pour la démo UPSERT."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    valides = df["StockCode"].str.match(MOTIF_PRODUIT) & (df["Quantity"] > 0) & (df["UnitPrice"] > 0)
    prod = df[valides].dropna(subset=["Description"]).copy()
    prod["Description"] = prod["Description"].str.strip().str.replace("|", "/", regex=False)

    cat = (prod.groupby("StockCode")
           .agg(description=("Description", lambda s: s.mode().iat[0]),
                list_price_gbp=("UnitPrice", "median"))
           .reset_index()
           .rename(columns={"StockCode": "stock_code"}))
    cat["list_price_gbp"] = cat["list_price_gbp"].round(2)
    cat.to_csv(RAW_DIR / "catalogue_produits.txt", sep="|", index=False)
    print(f"Catalogue v1 : {len(cat):,} produits")

    # v2 : 50 prix modifiés (+10 %) et 20 nouveaux produits
    rng = np.random.default_rng(42)
    cat2 = cat.copy()
    n_modif = min(50, len(cat2))
    idx = rng.choice(len(cat2), size=n_modif, replace=False)
    cat2.loc[idx, "list_price_gbp"] = (cat2.loc[idx, "list_price_gbp"] * 1.10).round(2)

    existants = set(cat2["stock_code"])
    nouveaux = [{"stock_code": f"99{i:03d}",
                 "description": f"NOUVEAU PRODUIT {i:02d}",
                 "list_price_gbp": round(float(rng.uniform(1, 15)), 2)}
                for i in range(1, 21) if f"99{i:03d}" not in existants]
    cat2 = pd.concat([cat2, pd.DataFrame(nouveaux)], ignore_index=True)
    cat2.to_csv(RAW_DIR / "catalogue_produits_v2.txt", sep="|", index=False)
    print(f"Catalogue v2 : {n_modif} prix modifiés, {len(nouveaux)} nouveaux produits")


def ecrire_clients(df: pd.DataFrame) -> None:
    """Liste des clients, qui sera chargée dans la table SQL crm.customers."""
    CRM_DIR.mkdir(parents=True, exist_ok=True)
    cl = df.dropna(subset=["CustomerID"])

    pays = cl.groupby("CustomerID")["Country"].agg(lambda s: s.mode().iat[0])
    premiere_date = cl.groupby("CustomerID")["InvoiceDate"].min().dt.date

    ventes = cl[(cl["Quantity"] > 0) & (cl["UnitPrice"] > 0)]
    depense = (ventes["Quantity"] * ventes["UnitPrice"]).groupby(ventes["CustomerID"]).sum()
    depense = depense.reindex(pays.index, fill_value=0)

    seuil_premium, seuil_regular = depense.quantile([0.9, 0.5])
    segment = np.select([depense >= seuil_premium, depense >= seuil_regular],
                        ["Premium", "Regular"], default="Occasional")

    clients = pd.DataFrame({
        "customer_id": pays.index.astype(int),
        "country": pays.values,
        "signup_date": premiere_date.values,
        "segment": segment,
    })
    clients.to_csv(CRM_DIR / "customers.csv", index=False)
    print(f"Clients : {len(clients):,} lignes dans {CRM_DIR / 'customers.csv'}")


def main() -> None:
    df = charger_excel(EXCEL)
    df = retirer_chevauchement(df)
    total = ecrire_fichiers_journaliers(df)
    assert total == len(df), "Nombre de lignes écrites différent du nombre de lignes attendues"
    ecrire_catalogue(df)
    ecrire_clients(df)
    print("Terminé.")


if __name__ == "__main__":
    main()
