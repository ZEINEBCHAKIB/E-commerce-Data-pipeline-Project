"""Connexion à l'entrepôt PostgreSQL (une seule place où l'adresse est définie)."""
import os

import psycopg2

DSN_PAR_DEFAUT = "postgresql://retail:retail@localhost:5432/retail_dw"


def get_connection():
    """Ouvre une nouvelle connexion. L'appelant la ferme (contextlib.closing)."""
    return psycopg2.connect(os.environ.get("WAREHOUSE_DSN", DSN_PAR_DEFAUT))
