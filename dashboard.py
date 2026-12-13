"""
dashboard.py : interface web du pipeline (Streamlit + Plotly).

  streamlit run dashboard.py

Trois pages :
  1. Graphe des DAGs : généré automatiquement depuis le code de dags/, coloré par
     statut (comme la vue Graph d'Airflow). L'état vient d'orchestrator_state.db.
  2. Dashboard ventes : lit le mart PostgreSQL avec filtres et onglets.
  3. Qualité et audit : réconciliation, taux de rejets, checkpoint streaming, audit.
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

st.set_page_config(
    page_title="Pipeline retail",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

ETAT_DB = os.environ.get("ORCH_DB", str(RACINE / "orchestrator_state.db"))

# Palette cohérente avec .streamlit/config.toml
PALETTE = ["#1D4ED8", "#0EA5E9", "#10B981", "#F59E0B", "#EF4444", "#6366F1"]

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


# ---------------------------------------------------------------- style & helpers
def injecter_style() -> None:
    """Applique un style homogène pour les cartes KPI et les sections."""
    st.markdown(
        """
        <style>
        .block-container {
            padding-top: 1.6rem;
            padding-bottom: 2rem;
        }
        [data-testid="stMetric"] {
            background-color: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-radius: 12px;
            padding: 14px 18px;
            box-shadow: 0 1px 3px rgba(15, 23, 42, 0.06);
        }
        [data-testid="stMetricLabel"] {
            color: #475569;
            font-size: 0.85rem;
            font-weight: 600;
        }
        [data-testid="stMetricValue"] {
            color: #0F172A;
            font-size: 1.55rem;
            font-weight: 700;
        }
        [data-testid="stSidebar"] {
            border-right: 1px solid #E2E8F0;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def formater_nombre(valeur: float, decimales: int = 0) -> str:
    """Formate un nombre avec des espaces comme séparateurs de milliers."""
    return f"{valeur:,.{decimales}f}".replace(",", " ")


def styliser_graphique(
    fig,
    titre_x: str = "",
    titre_y: str = "",
    hauteur: int = 380,
):
    """Uniformise l'apparence des graphiques Plotly."""
    fig.update_layout(
        height=hauteur,
        template="plotly_white",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="#FFFFFF",
        font=dict(color="#0F172A", size=12),
        title=dict(font=dict(size=16, color="#0F172A"), x=0.0, xanchor="left"),
        margin=dict(l=16, r=16, t=48, b=16),
        xaxis=dict(title=titre_x, showgrid=False, linecolor="#CBD5E1"),
        yaxis=dict(title=titre_y, gridcolor="#E2E8F0", zerolinecolor="#CBD5E1"),
        hoverlabel=dict(bgcolor="#FFFFFF", font_color="#0F172A"),
    )
    return fig


def mois_chevauches(df: pd.DataFrame, col_mois: str, date_debut, date_fin) -> pd.DataFrame:
    """Filtre une table mensuelle sur les mois couverts par [date_debut, date_fin]."""
    mois_debut = date_debut.replace(day=1)
    mois_fin = date_fin.replace(day=1)
    mois_col = df[col_mois].dt.date
    return df[(mois_col >= mois_debut) & (mois_col <= mois_fin)]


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
injecter_style()

st.sidebar.title("Pipeline Retail")
st.sidebar.caption("Pilotage, ventes et qualité des données")
page = st.sidebar.radio(
    "Navigation",
    ["Graphe des DAGs", "Dashboard ventes", "Qualité et audit"],
)
if st.sidebar.button("Rafraîchir les données", width="stretch"):
    st.cache_data.clear()
    st.rerun()
st.sidebar.divider()


# ============================================================ 1. GRAPHE
def page_graphe_dags() -> None:
    st.title("Graphe des DAGs")
    st.caption("Visualisation des workflows définis dans `dags/` et de leur état d'exécution.")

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
        idx = st.selectbox("Exécution (Run)", range(len(runs)), format_func=lambda i: libelles[i])
        run_id, _, etat_run, _ = runs[idx]
        etats = etats_taches(run_id)
        st.caption(f"run_id : `{run_id}`")

        nb_ok = sum(1 for e in etats.values() if e[0] == "success")
        nb_ko = sum(1 for e in etats.values() if e[0] in ("failed", "upstream_failed"))
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Statut du run", etat_run, border=True)
        k2.metric("Tâches du DAG", len(dag.tasks), border=True)
        k3.metric("Tâches réussies", nb_ok, border=True)
        k4.metric("Tâches en échec", nb_ko, border=True)
    else:
        st.info("Aucun run pour ce DAG. Lancez : `python -m orchestrator run " + choix + "`")
        etats = {}

    st.subheader("Dépendances des tâches")
    legende()
    st.graphviz_chart(dot_du_dag(dag, etats), width="stretch")

    if etats:
        st.subheader("Détail des tâches")
        tab = pd.DataFrame(
            [{"tâche": n, "état": e[0], "tentatives": e[1], "début": e[2], "fin": e[3], "erreur": e[4]}
             for n, e in etats.items()])
        st.dataframe(tab, width="stretch", hide_index=True)

    liens = [(d.dag_id, e, a.dag_id) for d in dags.values() for e in d.emits
             for a in dags.values() if e in a.subscribes]
    if liens:
        st.subheader("Découplage par événement")
        for src, ev, dst in liens:
            st.markdown(f"`{src}` ⟶ événement **{ev}** ⟶ `{dst}`")


# ============================================================ 2. VENTES
def page_dashboard_ventes() -> None:
    st.title("Dashboard ventes")
    st.caption("Analyse commerciale issue du datamart PostgreSQL (`mart.*`).")

    d = sql("SELECT * FROM mart.daily_sales ORDER BY sales_date")
    if d.empty:
        st.warning("Aucune donnée disponible dans `mart.daily_sales`. Lancez le pipeline ELT d'abord.")
        return

    d["sales_date"] = pd.to_datetime(d["sales_date"])
    for c in ("revenue_gbp", "revenue_eur", "revenue_usd"):
        d[c] = pd.to_numeric(d[c], errors="coerce")

    devise = st.sidebar.selectbox("Devise", ["gbp", "eur", "usd"], format_func=str.upper)
    col_ca = f"revenue_{devise}"
    sigle = devise.upper()

    date_min = d["sales_date"].min().date()
    date_max = d["sales_date"].max().date()
    periode = st.sidebar.date_input(
        "Période",
        value=(date_min, date_max),
        min_value=date_min,
        max_value=date_max,
    )
    if isinstance(periode, (tuple, list)):
        date_debut = periode[0]
        date_fin = periode[1] if len(periode) > 1 else periode[0]
    else:
        date_debut = date_fin = periode
    if date_debut > date_fin:
        date_debut, date_fin = date_fin, date_debut

    d_filtre = d[(d["sales_date"].dt.date >= date_debut) & (d["sales_date"].dt.date <= date_fin)]
    if d_filtre.empty:
        st.warning(f"Aucune vente enregistrée entre le {date_debut} et le {date_fin}.")
        return

    ca_total = float(d_filtre[col_ca].sum(skipna=True))
    nb_factures = int(d_filtre["nb_invoices"].sum())
    panier_moyen = ca_total / nb_factures if nb_factures > 0 else 0.0
    quantites = int(d_filtre["quantity"].sum())
    nb_jours = len(d_filtre)

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Chiffre d'affaires", f"{formater_nombre(ca_total)} {sigle}", border=True)
    c2.metric("Nombre de factures", formater_nombre(nb_factures), border=True)
    c3.metric("Panier moyen", f"{formater_nombre(panier_moyen, 2)} {sigle}", border=True)
    c4.metric("Quantités vendues", formater_nombre(quantites), border=True)
    c5.metric("Jours traités", formater_nombre(nb_jours), border=True)

    if devise != "gbp" and d_filtre[col_ca].isna().any():
        st.caption(
            f"⚠️ Certains jours n'ont pas de taux de change {sigle} renseigné dans `mart.daily_sales` "
            "(valeurs nulles ignorées dans le total)."
        )

    st.markdown(f"**Période sélectionnée** : du `{date_debut}` au `{date_fin}`")

    m = sql("SELECT * FROM mart.monthly_sales_country ORDER BY sales_month")
    if not m.empty:
        m["revenue_gbp"] = pd.to_numeric(m["revenue_gbp"], errors="coerce").fillna(0.0)
        m["sales_month"] = pd.to_datetime(m["sales_month"])
        m_filtre = mois_chevauches(m, "sales_month", date_debut, date_fin)
    else:
        m_filtre = m

    tab_vue, tab_pays, tab_produits, tab_retours = st.tabs(
        ["Vue générale", "Pays", "Produits", "Retours"]
    )

    with tab_vue:
        fig_jour = px.area(
            d_filtre,
            x="sales_date",
            y=col_ca,
            title=f"Évolution journalière du chiffre d'affaires ({sigle})",
            color_discrete_sequence=[PALETTE[0]],
            markers=True,
        )
        fig_jour.update_traces(hovertemplate="%{x|%Y-%m-%d}<br>CA : %{y:,.2f} " + sigle + "<extra></extra>")
        st.plotly_chart(styliser_graphique(fig_jour, "Date", f"Chiffre d'affaires ({sigle})"), width="stretch")

        st.subheader("Chiffre d'affaires mensuel")
        st.info(
            "ℹ️ **Portée des filtres (`mart.monthly_sales_country`)** : cette table est agrégée "
            "**par mois** (les mois entiers couverts par la période sélectionnée sont affichés) "
            "et uniquement en **GBP** (le filtre devise ne s'applique pas)."
        )
        if m_filtre.empty:
            st.warning("Aucune donnée mensuelle pour la période sélectionnée.")
        else:
            mois = m_filtre.groupby("sales_month", as_index=False)["revenue_gbp"].sum()
            fig_mois = px.bar(
                mois,
                x="sales_month",
                y="revenue_gbp",
                title="Chiffre d'affaires par mois (GBP)",
                color_discrete_sequence=[PALETTE[1]],
            )
            fig_mois.update_traces(hovertemplate="%{x|%Y-%m}<br>CA : %{y:,.2f} GBP<extra></extra>")
            st.plotly_chart(styliser_graphique(fig_mois, "Mois", "Chiffre d'affaires (GBP)"), width="stretch")

        st.subheader("Streaming : ventes par fenêtre de 15 minutes")
        st.info(
            "ℹ️ **Portée des filtres (`mart.stream_sales_window`)** : les fenêtres temps réel "
            "sont en **GBP uniquement** et ne sont pas filtrées par la période batch."
        )
        w = sql("SELECT * FROM mart.stream_sales_window ORDER BY window_start")
        if w.empty:
            st.info("Aucune fenêtre. Lancez : `python -m orchestrator run retail_streaming`")
        else:
            w["revenue_gbp"] = pd.to_numeric(w["revenue_gbp"], errors="coerce").fillna(0.0)
            fig_stream = px.bar(
                w,
                x="window_start",
                y="revenue_gbp",
                title="Chiffre d'affaires par fenêtre streaming (GBP)",
                color_discrete_sequence=[PALETTE[2]],
            )
            st.plotly_chart(styliser_graphique(fig_stream, "Début de fenêtre", "Chiffre d'affaires (GBP)"), width="stretch")

    with tab_pays:
        st.subheader("Performance par pays")
        st.info(
            "ℹ️ **Portée des filtres (`mart.monthly_sales_country`)** : cette table est agrégée "
            "**par mois** (les mois entiers couverts par la période sélectionnée sont affichés) "
            "et uniquement en **GBP** (le filtre devise ne s'applique pas)."
        )
        if m_filtre.empty:
            st.warning("Aucune donnée par pays pour les mois couverts par cette période.")
        else:
            pays = (
                m_filtre.groupby("country", as_index=False)
                .agg(revenue_gbp=("revenue_gbp", "sum"), nb_invoices=("nb_invoices", "sum"))
                .sort_values("revenue_gbp", ascending=False)
            )
            top_pays = pays.head(10)
            fig_pays = px.bar(
                top_pays,
                x="revenue_gbp",
                y="country",
                orientation="h",
                title="Top 10 pays par chiffre d'affaires (GBP)",
                color_discrete_sequence=[PALETTE[0]],
            )
            fig_pays.update_yaxes(autorange="reversed")
            fig_pays.update_traces(hovertemplate="%{y}<br>CA : %{x:,.2f} GBP<extra></extra>")
            st.plotly_chart(
                styliser_graphique(fig_pays, "Chiffre d'affaires (GBP)", "Pays", hauteur=420),
                width="stretch",
            )

            total_gbp = pays["revenue_gbp"].sum()
            pays_affiche = pays.copy()
            pays_affiche["part_ca_%"] = (
                (pays_affiche["revenue_gbp"] / total_gbp * 100).round(2) if total_gbp > 0 else 0.0
            )
            pays_affiche = pays_affiche.rename(
                columns={
                    "country": "Pays",
                    "revenue_gbp": "CA (GBP)",
                    "nb_invoices": "Factures",
                    "part_ca_%": "Part du CA (%)",
                }
            )
            st.dataframe(pays_affiche, width="stretch", hide_index=True)

    with tab_produits:
        st.subheader("Top produits")
        st.info(
            "ℹ️ **Filtres non applicables (`mart.top_products`)** : cette table est un classement "
            "global sans colonne de date et uniquement en **GBP**. Les filtres **Période** et "
            "**Devise** ne peuvent pas s'y appliquer."
        )
        top = sql(
            "SELECT rang, stock_code, description, quantity, revenue_gbp "
            "FROM mart.top_products ORDER BY rang LIMIT 10"
        )
        if top.empty:
            st.warning("Aucun produit dans `mart.top_products`.")
        else:
            top["revenue_gbp"] = pd.to_numeric(top["revenue_gbp"], errors="coerce").fillna(0.0)
            fig_prod = px.bar(
                top,
                x="revenue_gbp",
                y="description",
                orientation="h",
                title="Top 10 produits par chiffre d'affaires (GBP)",
                color_discrete_sequence=[PALETTE[3]],
            )
            fig_prod.update_yaxes(autorange="reversed")
            fig_prod.update_traces(hovertemplate="%{y}<br>CA : %{x:,.2f} GBP<extra></extra>")
            st.plotly_chart(
                styliser_graphique(fig_prod, "Chiffre d'affaires (GBP)", "Produit", hauteur=430),
                width="stretch",
            )
            st.dataframe(
                top.rename(
                    columns={
                        "rang": "Rang",
                        "stock_code": "Code",
                        "description": "Description",
                        "quantity": "Quantité",
                        "revenue_gbp": "CA (GBP)",
                    }
                ),
                width="stretch",
                hide_index=True,
            )

    with tab_retours:
        st.subheader("Suivi des retours et annulations")
        st.info(
            "ℹ️ **Portée des filtres (`mart.returns_summary`)** : cette table est agrégée "
            "**par mois** (les mois entiers couverts par la période sélectionnée sont affichés) "
            "et les montants retournés sont en **GBP uniquement** (le filtre devise ne s'applique pas)."
        )
        r = sql("SELECT * FROM mart.returns_summary ORDER BY return_month")
        if r.empty:
            st.warning("Aucune donnée de retour dans `mart.returns_summary`.")
        else:
            r["return_month"] = pd.to_datetime(r["return_month"])
            r["return_rate_pct"] = pd.to_numeric(r["return_rate"], errors="coerce").fillna(0.0) * 100
            r["returned_amount_gbp"] = pd.to_numeric(r["returned_amount_gbp"], errors="coerce").fillna(0.0)
            r_filtre = mois_chevauches(r, "return_month", date_debut, date_fin)

            if r_filtre.empty:
                st.warning("Aucun retour sur les mois couverts par cette période.")
            else:
                g1, g2 = st.columns(2)
                with g1:
                    fig_taux = px.line(
                        r_filtre,
                        x="return_month",
                        y="return_rate_pct",
                        title="Taux de retours mensuel (%)",
                        color_discrete_sequence=[PALETTE[4]],
                        markers=True,
                    )
                    fig_taux.update_traces(hovertemplate="%{x|%Y-%m}<br>Taux : %{y:.2f} %<extra></extra>")
                    st.plotly_chart(
                        styliser_graphique(fig_taux, "Mois", "Taux de retours (%)"),
                        width="stretch",
                    )
                with g2:
                    fig_mnt = px.bar(
                        r_filtre,
                        x="return_month",
                        y="returned_amount_gbp",
                        title="Montant des retours par mois (GBP)",
                        color_discrete_sequence=[PALETTE[5]],
                    )
                    fig_mnt.update_traces(hovertemplate="%{x|%Y-%m}<br>Montant : %{y:,.2f} GBP<extra></extra>")
                    st.plotly_chart(
                        styliser_graphique(fig_mnt, "Mois", "Montant retourné (GBP)"),
                        width="stretch",
                    )

                st.dataframe(
                    r_filtre[["return_month", "nb_return_lines", "returned_amount_gbp", "return_rate_pct"]].rename(
                        columns={
                            "return_month": "Mois",
                            "nb_return_lines": "Lignes annulées",
                            "returned_amount_gbp": "Montant retourné (GBP)",
                            "return_rate_pct": "Taux de retours (%)",
                        }
                    ),
                    width="stretch",
                    hide_index=True,
                )


# ============================================================ 3. QUALITÉ
def page_qualite_audit() -> None:
    st.title("Qualité et audit")
    st.caption("Contrôle de complétude, suivi des rejets et journal d'exécution du pipeline.")

    rec = sql("""
        SELECT (SELECT COUNT(*) FROM raw.transactions)              AS brutes,
               (SELECT COUNT(*) FROM staging.transactions_clean)    AS valides,
               (SELECT COUNT(*) FROM staging.transactions_rejected) AS rejetees""")
    brutes = int(rec["brutes"].iloc[0])
    valides = int(rec["valides"].iloc[0])
    rejetees = int(rec["rejetees"].iloc[0])
    ecart = brutes - valides - rejetees
    taux_rejet = (rejetees / brutes * 100) if brutes > 0 else 0.0
    rec["écart"] = ecart

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Lignes brutes (raw)", formater_nombre(brutes), border=True)
    k2.metric("Lignes valides (clean)", formater_nombre(valides), border=True)
    k3.metric("Lignes rejetées", formater_nombre(rejetees), border=True)
    k4.metric("Taux de lignes rejetées", f"{taux_rejet:.2f} %", border=True)

    st.subheader("Réconciliation globale (valides + rejetées = brutes)")
    if ecart == 0:
        st.success(
            f"Réconciliation OK : aucun écart détecté (`brutes = valides + rejetées = {formater_nombre(brutes)}`)."
        )
    else:
        st.error(
            f"Alerte réconciliation : écart de **{formater_nombre(ecart)}** ligne(s) "
            f"(brutes = {formater_nombre(brutes)}, valides + rejetées = {formater_nombre(valides + rejetees)})."
        )
    st.dataframe(rec, width="stretch", hide_index=True)

    st.subheader("Rejets par motif")
    rej = sql(
        "SELECT motif_rejet, COUNT(*) AS nb FROM staging.transactions_rejected "
        "GROUP BY 1 ORDER BY 2 DESC"
    )
    if rej.empty:
        st.info("Aucune ligne rejetée dans `staging.transactions_rejected`.")
    else:
        a, b = st.columns([1, 2])
        a.dataframe(
            rej.rename(columns={"motif_rejet": "Motif de rejet", "nb": "Nombre"}),
            width="stretch",
            hide_index=True,
        )
        fig_rej = px.bar(
            rej,
            x="nb",
            y="motif_rejet",
            orientation="h",
            title="Répartition des rejets par motif",
            color_discrete_sequence=[PALETTE[4]],
        )
        fig_rej.update_yaxes(autorange="reversed")
        b.plotly_chart(
            styliser_graphique(fig_rej, "Nombre de lignes", "Motif", hauteur=340),
            width="stretch",
        )

    st.subheader("Checkpoint du streaming")
    st.dataframe(sql("SELECT * FROM audit.stream_checkpoint"), width="stretch", hide_index=True)

    st.subheader("Journal d'audit (50 derniers)")
    st.dataframe(
        sql("SELECT * FROM audit.pipeline_runs ORDER BY 1 DESC LIMIT 50"),
        width="stretch",
        hide_index=True,
    )


if page == "Graphe des DAGs":
    page_graphe_dags()
elif page == "Dashboard ventes":
    page_dashboard_ventes()
else:
    page_qualite_audit()
