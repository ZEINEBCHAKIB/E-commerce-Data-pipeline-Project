"""
loaders.py : fonctions d'ingestion vers la couche raw.

Chaque fonction :
  - reçoit une connexion psycopg2 (le DAG la fournit via PostgresHook) ;
  - travaille dans UNE transaction : tout est validé ou tout est annulé ;
  - est idempotente : on supprime la partie concernée avant de la réinsérer,
    donc relancer la fonction ne crée pas de doublons ;
  - renvoie le nombre de lignes écrites.

Ce fichier ne dépend pas du moteur d'orchestration : on peut donc le tester seul.
"""
from contextlib import contextmanager
import csv
import logging
import os
from pathlib import Path

import requests

log = logging.getLogger(__name__)

DATA_DIR = Path(os.environ.get("DATA_DIR", str(Path(__file__).resolve().parents[2] / "data")))
INCOMING_DIR = DATA_DIR / "incoming"
RAW_DIR = DATA_DIR / "raw"
MANIFEST = DATA_DIR / "manifest_sources.csv"

COLONNES_ATTENDUES = ["InvoiceNo", "StockCode", "Description", "Quantity",
                      "InvoiceDate", "UnitPrice", "CustomerID", "Country"]

# API Frankfurter v1 (taux de la Banque centrale européenne)
API_TAUX = "https://api.frankfurter.dev/v1/{jour}"


# --------------------------------------------------------------------------
# Transactions (CSV journalier)
# --------------------------------------------------------------------------
def fichier_du_jour(jour: str) -> Path:
    return INCOMING_DIR / f"transactions_{jour}.csv"


def verifier_entete(chemin: Path) -> None:
    """Garde-fou minimal : le fichier doit avoir exactement les colonnes attendues."""
    with open(chemin, newline="", encoding="utf-8") as f:
        entete = next(csv.reader(f), [])
    if entete != COLONNES_ATTENDUES:
        raise ValueError(
            f"En-tête inattendu dans {chemin.name}.\n"
            f"  attendu : {COLONNES_ATTENDUES}\n  reçu    : {entete}"
        )


def nb_lignes_attendu(jour: str):
    """Lit le nombre de lignes prévu pour ce jour dans le manifeste (None si absent)."""
    if not MANIFEST.exists():
        return None
    with open(MANIFEST, newline="", encoding="utf-8") as f:
        for ligne in csv.DictReader(f):
            if ligne["jour"] == jour:
                return int(ligne["nb_lignes"])
    return None


@contextmanager
def _transaction(conn):
    """Ouvre un bloc transactionnel committé sans fermer conn (compatible psycopg3 et psycopg2)."""
    if hasattr(conn, "transaction"):
        if not getattr(conn, "autocommit", False) and conn.info.transaction_status.name != "IDLE":
            conn.commit()
        with conn.transaction():
            yield
    else:
        with conn:
            yield


def _copy_csv(cur, sql_copy: str, file_obj) -> None:
    """Copie un flux CSV vers PostgreSQL (compatible psycopg3 et psycopg2)."""
    if hasattr(cur, "copy_expert"):
        cur.copy_expert(sql_copy, file_obj)
    else:
        with cur.copy(sql_copy) as copy:
            while chunk := file_obj.read(65536):
                copy.write(chunk)


def load_transactions(conn, jour: str) -> int:
    chemin = fichier_du_jour(jour)
    if not chemin.exists():
        raise FileNotFoundError(f"Fichier introuvable : {chemin}")
    verifier_entete(chemin)

    with _transaction(conn):  # commit si tout va bien, rollback sinon, sans fermer conn
        with conn.cursor() as cur:
            # 1. idempotence : on retire ce qui existe déjà pour ce jour
            cur.execute("DELETE FROM raw.transactions WHERE file_date = %s", (jour,))
            log.info("Lignes supprimées avant rechargement : %s", cur.rowcount)

            # 2. chargement rapide du CSV dans une table temporaire
            cur.execute("""
                CREATE TEMP TABLE tmp_transactions (
                    invoice_no text, stock_code text, description text, quantity text,
                    invoice_date text, unit_price text, customer_id text, country text
                ) ON COMMIT DROP
            """)
            with open(chemin, newline="", encoding="utf-8") as f:
                _copy_csv(cur, "COPY tmp_transactions FROM STDIN WITH (FORMAT csv, HEADER true)", f)

            # 3. insertion dans raw avec le nom du fichier et la date
            cur.execute("""
                INSERT INTO raw.transactions
                    (invoice_no, stock_code, description, quantity, invoice_date,
                     unit_price, customer_id, country, source_file, file_date)
                SELECT invoice_no, stock_code, description, quantity, invoice_date,
                       unit_price, customer_id, country, %s, %s::date
                FROM tmp_transactions
            """, (chemin.name, jour))
            nb = cur.rowcount

            # 4. contrôles : fichier non vide et même nombre de lignes que le manifeste
            if nb == 0:
                raise ValueError(f"{chemin.name} ne contient aucune ligne")
            attendu = nb_lignes_attendu(jour)
            if attendu is not None and attendu != nb:
                raise ValueError(f"{chemin.name} : {nb} lignes chargées, {attendu} attendues")

    log.info("Transactions %s : %s lignes chargées dans raw.transactions", jour, nb)
    return nb


# --------------------------------------------------------------------------
# Catalogue produits (fichier plat TXT, séparateur |)
# --------------------------------------------------------------------------
def load_catalogue(conn, nom_fichier: str = "catalogue_produits.txt") -> int:
    chemin = RAW_DIR / nom_fichier
    if not chemin.exists():
        raise FileNotFoundError(f"Fichier introuvable : {chemin}")

    with _transaction(conn):
        with conn.cursor() as cur:
            cur.execute("DELETE FROM raw.catalogue_produits WHERE source_file = %s", (nom_fichier,))
            cur.execute("""
                CREATE TEMP TABLE tmp_catalogue (
                    stock_code text, description text, list_price_gbp text
                ) ON COMMIT DROP
            """)
            with open(chemin, newline="", encoding="utf-8") as f:
                _copy_csv(
                    cur,
                    "COPY tmp_catalogue FROM STDIN WITH (FORMAT csv, DELIMITER '|', HEADER true)",
                    f,
                )
            cur.execute("""
                INSERT INTO raw.catalogue_produits (stock_code, description, list_price_gbp, source_file)
                SELECT stock_code, description, list_price_gbp, %s FROM tmp_catalogue
            """, (nom_fichier,))
            nb = cur.rowcount
            if nb == 0:
                raise ValueError(f"{nom_fichier} ne contient aucune ligne")

    log.info("Catalogue %s : %s produits chargés dans raw.catalogue_produits", nom_fichier, nb)
    return nb


# --------------------------------------------------------------------------
# Taux de change (API)
# --------------------------------------------------------------------------
def load_exchange_rates(conn, jour: str, base: str = "GBP", devises=("EUR", "USD")) -> int:
    url = API_TAUX.format(jour=jour)
    log.info("Appel de l'API : %s (base=%s, symbols=%s)", url, base, ",".join(devises))
    reponse = requests.get(url, params={"base": base, "symbols": ",".join(devises)}, timeout=15)
    reponse.raise_for_status()  # lève une erreur si l'API répond 4xx/5xx : le moteur fera un retry
    donnees = reponse.json()

    taux = donnees.get("rates") or {}
    if not taux:
        raise ValueError(f"L'API n'a renvoyé aucun taux pour {jour} : {donnees}")

    lignes = [(jour, donnees["date"], donnees["base"], devise, valeur)
              for devise, valeur in taux.items()]

    with _transaction(conn):
        with conn.cursor() as cur:
            cur.execute("DELETE FROM raw.exchange_rates WHERE requested_date = %s AND base_currency = %s",
                        (jour, base))
            cur.executemany("""
                INSERT INTO raw.exchange_rates
                    (requested_date, rate_date, base_currency, target_currency, rate)
                VALUES (%s, %s, %s, %s, %s)
            """, lignes)

    log.info("Taux %s : %s devises chargées (date renvoyée par l'API : %s)", jour, len(lignes), donnees["date"])
    return len(lignes)


# --------------------------------------------------------------------------
# Clients (base SQL du CRM)
# --------------------------------------------------------------------------
def load_crm_customers(conn) -> int:
    """Lit crm.customers (extraction) puis remplace raw.crm_customers (chargement).

    Ici le CRM est dans la même base que l'entrepôt. Pour une vraie source séparée,
    il suffirait d'ouvrir une seconde connexion pour la lecture.
    """
    with _transaction(conn):
        with conn.cursor() as cur:
            cur.execute("SELECT customer_id, country, signup_date, segment FROM crm.customers")
            lignes = cur.fetchall()
            if not lignes:
                raise ValueError("crm.customers est vide")

            cur.execute("TRUNCATE raw.crm_customers")  # idempotent : copie complète à chaque run
            cur.executemany("""
                INSERT INTO raw.crm_customers (customer_id, country, signup_date, segment)
                VALUES (%s, %s, %s, %s)
            """, lignes)

    log.info("CRM : %s clients copiés dans raw.crm_customers", len(lignes))
    return len(lignes)
