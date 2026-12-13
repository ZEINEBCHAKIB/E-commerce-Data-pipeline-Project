"""
dashboard.py : interface web du pipeline (Streamlit).

  streamlit run dashboard.py

Trois pages :
  1. Graphe des DAGs : généré automatiquement depuis le code de dags/, coloré par
     statut (comme la vue Graph d'Airflow). L'état vient d'orchestrator_state.db.
  2. Dashboard ventes : lit le mart PostgreSQL.
  3. Qualité et audit : audit.pipeline_runs, checkpoint du streaming, rejets.
"""
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

RACINE = Path(__file__).resolve().parent
for chemin in (RACINE / "src", RACINE):
    if str(chemin) not in sys.path:
        sys.path.insert(0, str(chemin))

from db import get_connection                # noqa: E402
from orchestrator.cli import charger_dags    # noqa: E402

st.set_page_config(page_title="Pipeline retail", layout="wide")

ETAT_DB = os.environ.get("ORCH_DB", str(RACINE / "orchestrator_state.db"))

# Couleurs par statut (même idée qu'Airflow)
COULEURS = {
    "success":         ("#2ecc71", "#ffffff"),
    "running":         ("#a6e22e", "#000000"),
    "up_for_retry":    ("#f1c40f", "#000000"),
    "failed":          ("#e74c3c", "#ffffff"),
    "upstream_failed": ("#e67e22", "#ffffff"),
    "skipped":         ("#bdc3c7", "#000000"),
    "pending":         ("#ffffff", "#000000"),
    "aucun":           ("#ffffff", "#000000"),
}


# ---------------------------------------------------------------- données
@st.cache_data(ttl=60)
def sql(requete: str) -> pd.DataFrame:
    with closing(get_connection()) as conn, conn.cursor() as cur:
        cur.execute(requete)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


@st.cache_resource
def dags_charges() -> dict:
    return {d.dag_id: d for d in charger_dags(RACINE / "dags")}


def etat_db(requete: str, args: tuple = ()) -> list[tuple]:
    if not Path(ETAT_DB).exists():
        return []
    with closing(sqlite3.connect(ETAT_DB)) as conn:
        return conn.execute(requete, args).fetchall()


def liste_runs(dag_id: str) -> list[tuple]:
    return etat_db(
        "SELECT run_id, run_date, state, started_at FROM dag_runs "
        "WHERE dag_id = ? ORDER BY started_at DESC LIMIT 50", (dag_id,))


def etats_taches(run_id: str) -> dict[str, tuple]:
    rows = etat_db(
        "SELECT task_id, state, try_number, started_at, ended_at, error "
        "FROM task_instances WHERE run_id = ?", (run_id,))
    return {r[0]: r[1:] for r in rows}


def dot_du_dag(dag, etats: dict[str, tuple]) -> str:
    """Graphviz : un noeud par tâche, une flèche par dépendance, couleur = statut."""
    lignes = [
        "digraph {", "rankdir=LR;", 'bgcolor="transparent";',
        'node [shape=box, style="rounded,filled,bold", fontname="Helvetica", '
        'fontsize=11, margin="0.18,0.10", penwidth=2];',
        'edge [color="#7f8c8d", arrowsize=0.8];',
    ]
    for nom, t in dag.tasks.items():
        etat = etats.get(nom, ("aucun",))[0]
        fond, texte = COULEURS.get(etat, COULEURS["aucun"])
        essais = etats.get(nom, (None, 0))[1]
        details = []
        if t.branch:
            details.append("branche")
        if t.retries:
            details.append(f"retries={t.retries}")
        if t.timeout:
            details.append(f"timeout={int(t.timeout)}s")
        if t.trigger_rule != "all_success":
            details.append(t.trigger_rule)
        if essais and essais > 1:
            details.append(f"{essais} essais")
        sous_titre = "\\n" + " | ".join(details) if details else ""
        forme = ", shape=diamond" if t.branch else ""
        lignes.append(
            f'"{nom}" [label="{nom}\\n[{etat}]{sous_titre}", fillcolor="{fond}", '
            f'fontcolor="{texte}"{forme}];')
    for nom, t in dag.tasks.items():
        for amont in t.upstream:
            lignes.append(f'"{amont}" -> "{nom}";')
    lignes.append("}")
    return "\n".join(lignes)


def legende() -> None:
    cols = st.columns(len(COULEURS) - 1)
    for col, (etat, (fond, texte)) in zip(cols, list(COULEURS.items())[:-1]):
        col.markdown(
            f'<div style="background:{fond};color:{texte};padding:4px 8px;border-radius:6px;'
            f'border:1px solid #999;text-align:center;font-size:12px">{etat}</div>',
            unsafe_allow_html=True)


# ---------------------------------------------------------------- pages
page = st.sidebar.radio("Page", ["Graphe des DAGs", "Dashboard ventes", "Qualité et audit"])
if st.sidebar.button("Rafraîchir"):
    st.cache_data.clear()
    st.rerun()

# ============================================================ 1. GRAPHE
if page == "Graphe des DAGs":
    st.title("Graphe des DAGs")
    dags = dags_charges()
    if not dags:
        st.error("Aucun DAG trouvé dans dags/.")
        st.stop()

    choix = st.sidebar.selectbox("DAG", sorted(dags))
    dag = dags[choix]
    runs = liste_runs(choix)

    entete = f"**Planification** : `{dag.schedule or 'manuelle'}`"
    if dag.emits:
        entete += f"  |  **Émet** : `{', '.join(dag.emits)}`"
    if dag.subscribes:
        entete += f"  |  **S'abonne à** : `{', '.join(dag.subscribes)}`"
    st.markdown(entete)

    if runs:
        libelles = [f"{r[1]}  |  {r[2]}  |  {r[3]}" for r in runs]
        idx = st.selectbox("Run", range(len(runs)), format_func=lambda i: libelles[i])
        run_id = runs[idx][0]
        etats = etats_taches(run_id)
        st.caption(f"run_id : {run_id}")
    else:
        st.info("Aucun run pour ce DAG. Lancez : python -m orchestrator run " + choix)
        etats = {}

    legende()
    st.graphviz_chart(dot_du_dag(dag, etats), use_container_width=True)

    if etats:
        st.subheader("Détail des tâches")
        tab = pd.DataFrame(
            [{"tâche": n, "état": e[0], "tentatives": e[1], "début": e[2], "fin": e[3], "erreur": e[4]}
             for n, e in etats.items()])
        st.dataframe(tab, use_container_width=True, hide_index=True)

    # Lien entre DAGs : événement
    liens = [(d.dag_id, e, a.dag_id) for d in dags.values() for e in d.emits
             for a in dags.values() if e in a.subscribes]
    if liens:
        st.subheader("Découplage par événement")
        for src, ev, dst in liens:
            st.markdown(f"`{src}` ⟶ événement **{ev}** ⟶ `{dst}`")

# ============================================================ 2. VENTES
elif page == "Dashboard ventes":
    st.title("Ventes retail")
    d = sql("SELECT * FROM mart.daily_sales ORDER BY sales_date")
    d["sales_date"] = pd.to_datetime(d["sales_date"])
    for c in ("revenue_gbp", "revenue_eur", "revenue_usd"):
        d[c] = d[c].astype(float)

    devise = st.sidebar.selectbox("Devise", ["gbp", "eur", "usd"])
    col = f"revenue_{devise}"

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Chiffre d'affaires", f"{d[col].sum():,.0f} {devise.upper()}")
    c2.metric("Factures", f"{int(d['nb_invoices'].sum()):,}")
    c3.metric("Quantités vendues", f"{int(d['quantity'].sum()):,}")
    c4.metric("Jours traités", len(d))

    st.plotly_chart(px.line(d, x="sales_date", y=col, title="Chiffre d'affaires par jour"),
                    use_container_width=True)

    g1, g2 = st.columns(2)
    m = sql("SELECT * FROM mart.monthly_sales_country")
    m["revenue_gbp"] = m["revenue_gbp"].astype(float)
    m["sales_month"] = pd.to_datetime(m["sales_month"])

    with g1:
        mois = m.groupby("sales_month", as_index=False)["revenue_gbp"].sum()
        st.plotly_chart(px.bar(mois, x="sales_month", y="revenue_gbp",
                               title="Chiffre d'affaires par mois (GBP)"),
                        use_container_width=True)
    with g2:
        pays = (m.groupby("country", as_index=False)["revenue_gbp"].sum()
                .sort_values("revenue_gbp", ascending=False).head(10))
        st.plotly_chart(px.bar(pays, x="revenue_gbp", y="country", orientation="h",
                               title="Top 10 pays (GBP)").update_yaxes(autorange="reversed"),
                        use_container_width=True)

    g3, g4 = st.columns(2)
    with g3:
        top = sql("SELECT description, revenue_gbp FROM mart.top_products ORDER BY rang LIMIT 10")
        top["revenue_gbp"] = top["revenue_gbp"].astype(float)
        st.plotly_chart(px.bar(top, x="revenue_gbp", y="description", orientation="h",
                               title="Top 10 produits (GBP)").update_yaxes(autorange="reversed"),
                        use_container_width=True)
    with g4:
        r = sql("SELECT * FROM mart.returns_summary ORDER BY return_month")
        r["return_rate"] = r["return_rate"].astype(float) * 100
        st.plotly_chart(px.line(r, x="return_month", y="return_rate",
                                title="Taux de retours (%)"),
                        use_container_width=True)

    st.subheader("Streaming : ventes par fenêtre de 15 minutes")
    w = sql("SELECT * FROM mart.stream_sales_window ORDER BY window_start")
    if w.empty:
        st.info("Aucune fenêtre. Lancez : python -m orchestrator run retail_streaming")
    else:
        w["revenue_gbp"] = w["revenue_gbp"].astype(float)
        st.plotly_chart(px.bar(w, x="window_start", y="revenue_gbp"), use_container_width=True)

# ============================================================ 3. QUALITÉ
else:
    st.title("Qualité et audit")

    st.subheader("Rejets par motif")
    rej = sql("SELECT motif_rejet, COUNT(*) AS nb FROM staging.transactions_rejected "
              "GROUP BY 1 ORDER BY 2 DESC")
    a, b = st.columns([1, 2])
    a.dataframe(rej, use_container_width=True, hide_index=True)
    b.plotly_chart(px.bar(rej, x="motif_rejet", y="nb"), use_container_width=True)

    st.subheader("Réconciliation globale (valides + rejetées = brutes)")
    rec = sql("""
        SELECT (SELECT COUNT(*) FROM raw.transactions)              AS brutes,
               (SELECT COUNT(*) FROM staging.transactions_clean)    AS valides,
               (SELECT COUNT(*) FROM staging.transactions_rejected) AS rejetees""")
    rec["écart"] = rec["brutes"] - rec["valides"] - rec["rejetees"]
    st.dataframe(rec, use_container_width=True, hide_index=True)

    st.subheader("Checkpoint du streaming")
    st.dataframe(sql("SELECT * FROM audit.stream_checkpoint"),
                 use_container_width=True, hide_index=True)

    st.subheader("Journal d'audit (50 derniers)")
    st.dataframe(sql("SELECT * FROM audit.pipeline_runs ORDER BY 1 DESC LIMIT 50"),
                 use_container_width=True, hide_index=True)
