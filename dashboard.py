"""
dashboard.py : visualisation des ventes (Streamlit + Plotly).

    streamlit run dashboard.py

Une seule page. Toutes les données viennent des tables `mart.*` de la base
PostgreSQL `retail_dw` (aucun fichier .dump ni orchestrator_state.db n'est lu ici).

Connexion : variable d'environnement WAREHOUSE_DSN, sinon
    postgresql://retail:retail@localhost:5432/retail_dw

Organisation du fichier :
  1. Imports et chemins
  2. Configuration
  3. Style et helpers d'affichage
  4. Accès aux données (mart.*)
  5. Filtres et KPI
  6. Onglets : Vue générale, Pays, Produits, Retours
  7. Point d'entrée
"""
# ============================================================ 1. IMPORTS ET CHEMINS
import sys
from contextlib import closing
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

RACINE = Path(__file__).resolve().parent
for chemin in (RACINE / "src", RACINE):
    if str(chemin) not in sys.path:
        sys.path.insert(0, str(chemin))

from db import get_connection  # noqa: E402


# ============================================================ 2. CONFIGURATION
st.set_page_config(
    page_title="Dashboard ventes",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Palette cohérente avec .streamlit/config.toml
BLEU, CYAN, VERT, ORANGE, ROUGE, INDIGO = (
    "#1D4ED8", "#0EA5E9", "#10B981", "#F59E0B", "#EF4444", "#6366F1")

MSG_MENSUEL = (
    "ℹ️ **Portée des filtres (`mart.{table}`)** : table agrégée **par mois** "
    "(les mois entiers couverts par la période sélectionnée sont affichés) et {unite} "
    "(le filtre devise ne s'applique pas)."
)


# ============================================================ 3. STYLE ET HELPERS D'AFFICHAGE
def injecter_style() -> None:
    st.markdown(
        """
        <style>
        .block-container { padding-top: 1.6rem; padding-bottom: 2rem; }
        [data-testid="stMetric"] {
            background-color: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-radius: 12px;
            padding: 14px 18px;
            box-shadow: 0 1px 3px rgba(15, 23, 42, 0.06);
        }
        [data-testid="stMetricLabel"] { color: #475569; font-size: 0.85rem; font-weight: 600; }
        [data-testid="stMetricValue"] { color: #0F172A; font-size: 1.55rem; font-weight: 700; }
        [data-testid="stSidebar"] { border-right: 1px solid #E2E8F0; }
        </style>
        """,
        unsafe_allow_html=True,
    )


def formater_nombre(valeur: float, decimales: int = 0) -> str:
    """Nombre avec des espaces comme séparateurs de milliers."""
    return f"{valeur:,.{decimales}f}".replace(",", " ")


def afficher_graphique(fig, titre_x: str = "", titre_y: str = "", hauteur: int = 380, conteneur=st) -> None:
    """Applique l'apparence commune puis affiche le graphique."""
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
    conteneur.plotly_chart(fig, width="stretch")


def afficher_tableau(df: pd.DataFrame, colonnes: dict[str, str]) -> None:
    st.dataframe(df.rename(columns=colonnes), width="stretch", hide_index=True)


def note_mensuelle(table: str, unite: str = "uniquement en **GBP**") -> None:
    st.info(MSG_MENSUEL.format(table=table, unite=unite))


def mois_chevauches(df: pd.DataFrame, col_mois: str, debut: date, fin: date) -> pd.DataFrame:
    """Garde les mois couverts par [debut, fin]."""
    mois = df[col_mois].dt.date
    return df[(mois >= debut.replace(day=1)) & (mois <= fin.replace(day=1))]


def en_numerique(df: pd.DataFrame, colonnes: tuple[str, ...], defaut: float | None = None) -> None:
    for c in colonnes:
        df[c] = pd.to_numeric(df[c], errors="coerce")
        if defaut is not None:
            df[c] = df[c].fillna(defaut)


# ============================================================ 4. ACCÈS AUX DONNÉES (mart.*)
@st.cache_data(ttl=60)
def sql(requete: str) -> pd.DataFrame:
    """Requête sur PostgreSQL, résultat mis en cache 60 s."""
    with closing(get_connection()) as conn, conn.cursor() as cur:
        cur.execute(requete)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def charger_ventes_journalieres() -> pd.DataFrame:
    d = sql("SELECT * FROM mart.daily_sales ORDER BY sales_date")
    if not d.empty:
        d["sales_date"] = pd.to_datetime(d["sales_date"])
        en_numerique(d, ("revenue_gbp", "revenue_eur", "revenue_usd"))
    return d


def charger_ventes_mensuelles_pays() -> pd.DataFrame:
    m = sql("SELECT * FROM mart.monthly_sales_country ORDER BY sales_month")
    if not m.empty:
        m["sales_month"] = pd.to_datetime(m["sales_month"])
        en_numerique(m, ("revenue_gbp",), defaut=0.0)
    return m


def charger_fenetres_streaming() -> pd.DataFrame:
    w = sql("SELECT * FROM mart.stream_sales_window ORDER BY window_start")
    if not w.empty:
        en_numerique(w, ("revenue_gbp",), defaut=0.0)
    return w


def charger_top_produits() -> pd.DataFrame:
    top = sql(
        "SELECT rang, stock_code, description, quantity, revenue_gbp "
        "FROM mart.top_products ORDER BY rang LIMIT 10")
    if not top.empty:
        en_numerique(top, ("revenue_gbp",), defaut=0.0)
    return top


def charger_retours() -> pd.DataFrame:
    r = sql("SELECT * FROM mart.returns_summary ORDER BY return_month")
    if not r.empty:
        r["return_month"] = pd.to_datetime(r["return_month"])
        r["return_rate_pct"] = pd.to_numeric(r["return_rate"], errors="coerce").fillna(0.0) * 100
        en_numerique(r, ("returned_amount_gbp",), defaut=0.0)
    return r


# ============================================================ 5. FILTRES ET KPI
@dataclass(frozen=True)
class Filtres:
    date_debut: date
    date_fin: date
    devise: str

    @property
    def col_ca(self) -> str:
        return f"revenue_{self.devise}"

    @property
    def sigle(self) -> str:
        return self.devise.upper()


def filtres_sidebar(d: pd.DataFrame) -> Filtres:
    st.sidebar.title("Dashboard ventes")
    st.sidebar.caption("Données du datamart PostgreSQL (`mart.*`)")
    if st.sidebar.button("Rafraîchir les données", width="stretch"):
        st.cache_data.clear()
        st.rerun()
    st.sidebar.divider()

    devise = st.sidebar.selectbox("Devise", ["gbp", "eur", "usd"], format_func=str.upper)
    date_min, date_max = d["sales_date"].min().date(), d["sales_date"].max().date()
    periode = st.sidebar.date_input(
        "Période", value=(date_min, date_max), min_value=date_min, max_value=date_max)

    if isinstance(periode, (tuple, list)):
        debut = periode[0]
        fin = periode[1] if len(periode) > 1 else periode[0]
    else:
        debut = fin = periode
    if debut > fin:
        debut, fin = fin, debut
    return Filtres(debut, fin, devise)


def kpis_ventes(d: pd.DataFrame, f: Filtres) -> None:
    ca_total = float(d[f.col_ca].sum(skipna=True))
    nb_factures = int(d["nb_invoices"].sum())
    panier_moyen = ca_total / nb_factures if nb_factures > 0 else 0.0

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Chiffre d'affaires", f"{formater_nombre(ca_total)} {f.sigle}", border=True)
    c2.metric("Nombre de factures", formater_nombre(nb_factures), border=True)
    c3.metric("Panier moyen", f"{formater_nombre(panier_moyen, 2)} {f.sigle}", border=True)
    c4.metric("Quantités vendues", formater_nombre(int(d["quantity"].sum())), border=True)
    c5.metric("Jours traités", formater_nombre(len(d)), border=True)

    if f.devise != "gbp" and d[f.col_ca].isna().any():
        st.caption(
            f"⚠️ Certains jours n'ont pas de taux de change {f.sigle} dans "
            "`mart.daily_sales` (valeurs nulles ignorées dans le total).")
    st.markdown(f"**Période sélectionnée** : du `{f.date_debut}` au `{f.date_fin}`")


# ============================================================ 6. ONGLETS
def onglet_vue_generale(d: pd.DataFrame, m_filtre: pd.DataFrame, f: Filtres) -> None:
    fig = px.area(
        d, x="sales_date", y=f.col_ca, markers=True, color_discrete_sequence=[BLEU],
        title=f"Évolution journalière du chiffre d'affaires ({f.sigle})")
    fig.update_traces(hovertemplate="%{x|%Y-%m-%d}<br>CA : %{y:,.2f} " + f.sigle + "<extra></extra>")
    afficher_graphique(fig, "Date", f"Chiffre d'affaires ({f.sigle})")

    st.subheader("Chiffre d'affaires mensuel")
    note_mensuelle("monthly_sales_country")
    if m_filtre.empty:
        st.warning("Aucune donnée mensuelle pour la période sélectionnée.")
    else:
        mois = m_filtre.groupby("sales_month", as_index=False)["revenue_gbp"].sum()
        fig = px.bar(
            mois, x="sales_month", y="revenue_gbp", color_discrete_sequence=[CYAN],
            title="Chiffre d'affaires par mois (GBP)")
        fig.update_traces(hovertemplate="%{x|%Y-%m}<br>CA : %{y:,.2f} GBP<extra></extra>")
        afficher_graphique(fig, "Mois", "Chiffre d'affaires (GBP)")

    st.subheader("Streaming : ventes par fenêtre de 15 minutes")
    st.info(
        "ℹ️ **Portée des filtres (`mart.stream_sales_window`)** : fenêtres temps réel en "
        "**GBP uniquement**, non filtrées par la période.")
    w = charger_fenetres_streaming()
    if w.empty:
        st.info("Aucune fenêtre de streaming dans `mart.stream_sales_window`.")
    else:
        fig = px.bar(
            w, x="window_start", y="revenue_gbp", color_discrete_sequence=[VERT],
            title="Chiffre d'affaires par fenêtre streaming (GBP)")
        afficher_graphique(fig, "Début de fenêtre", "Chiffre d'affaires (GBP)")


def onglet_pays(m_filtre: pd.DataFrame) -> None:
    st.subheader("Performance par pays")
    note_mensuelle("monthly_sales_country")
    if m_filtre.empty:
        st.warning("Aucune donnée par pays pour les mois couverts par cette période.")
        return

    pays = (
        m_filtre.groupby("country", as_index=False)
        .agg(revenue_gbp=("revenue_gbp", "sum"), nb_invoices=("nb_invoices", "sum"))
        .sort_values("revenue_gbp", ascending=False)
    )
    fig = px.bar(
        pays.head(10), x="revenue_gbp", y="country", orientation="h",
        color_discrete_sequence=[BLEU], title="Top 10 pays par chiffre d'affaires (GBP)")
    fig.update_yaxes(autorange="reversed")
    fig.update_traces(hovertemplate="%{y}<br>CA : %{x:,.2f} GBP<extra></extra>")
    afficher_graphique(fig, "Chiffre d'affaires (GBP)", "Pays", hauteur=420)

    total = pays["revenue_gbp"].sum()
    pays["part_ca_%"] = (pays["revenue_gbp"] / total * 100).round(2) if total > 0 else 0.0
    afficher_tableau(pays, {
        "country": "Pays", "revenue_gbp": "CA (GBP)",
        "nb_invoices": "Factures", "part_ca_%": "Part du CA (%)"})


def onglet_produits() -> None:
    st.subheader("Top produits")
    st.info(
        "ℹ️ **Filtres non applicables (`mart.top_products`)** : classement global, sans "
        "colonne de date, en **GBP uniquement**.")
    top = charger_top_produits()
    if top.empty:
        st.warning("Aucun produit dans `mart.top_products`.")
        return

    fig = px.bar(
        top, x="revenue_gbp", y="description", orientation="h",
        color_discrete_sequence=[ORANGE], title="Top 10 produits par chiffre d'affaires (GBP)")
    fig.update_yaxes(autorange="reversed")
    fig.update_traces(hovertemplate="%{y}<br>CA : %{x:,.2f} GBP<extra></extra>")
    afficher_graphique(fig, "Chiffre d'affaires (GBP)", "Produit", hauteur=430)
    afficher_tableau(top, {
        "rang": "Rang", "stock_code": "Code", "description": "Description",
        "quantity": "Quantité", "revenue_gbp": "CA (GBP)"})


def onglet_retours(f: Filtres) -> None:
    st.subheader("Suivi des retours et annulations")
    note_mensuelle("returns_summary", "les montants retournés sont en **GBP uniquement**")
    r = charger_retours()
    if r.empty:
        st.warning("Aucune donnée de retour dans `mart.returns_summary`.")
        return

    r_filtre = mois_chevauches(r, "return_month", f.date_debut, f.date_fin)
    if r_filtre.empty:
        st.warning("Aucun retour sur les mois couverts par cette période.")
        return

    g1, g2 = st.columns(2)
    fig = px.line(
        r_filtre, x="return_month", y="return_rate_pct", markers=True,
        color_discrete_sequence=[ROUGE], title="Taux de retours mensuel (%)")
    fig.update_traces(hovertemplate="%{x|%Y-%m}<br>Taux : %{y:.2f} %<extra></extra>")
    afficher_graphique(fig, "Mois", "Taux de retours (%)", conteneur=g1)

    fig = px.bar(
        r_filtre, x="return_month", y="returned_amount_gbp",
        color_discrete_sequence=[INDIGO], title="Montant des retours par mois (GBP)")
    fig.update_traces(hovertemplate="%{x|%Y-%m}<br>Montant : %{y:,.2f} GBP<extra></extra>")
    afficher_graphique(fig, "Mois", "Montant retourné (GBP)", conteneur=g2)

    afficher_tableau(
        r_filtre[["return_month", "nb_return_lines", "returned_amount_gbp", "return_rate_pct"]],
        {"return_month": "Mois", "nb_return_lines": "Lignes annulées",
         "returned_amount_gbp": "Montant retourné (GBP)", "return_rate_pct": "Taux de retours (%)"})


# ============================================================ 7. POINT D'ENTRÉE
def main() -> None:
    injecter_style()
    st.title("Dashboard ventes")
    st.caption("Analyse commerciale issue du datamart PostgreSQL (`mart.*`).")

    try:
        d = charger_ventes_journalieres()
    except psycopg2.Error as exc:
        st.error(
            "Connexion à PostgreSQL impossible. Vérifiez que le service est démarré et que "
            "la base `retail_dw` existe (adresse par défaut : "
            "`postgresql://retail:retail@localhost:5432/retail_dw`, modifiable avec la "
            "variable d'environnement `WAREHOUSE_DSN`).")
        st.code(str(exc).strip())
        st.stop()

    if d.empty:
        st.warning("Aucune donnée dans `mart.daily_sales` : la base est vide ou n'a pas été restaurée.")
        st.stop()

    f = filtres_sidebar(d)
    d_filtre = d[(d["sales_date"].dt.date >= f.date_debut) & (d["sales_date"].dt.date <= f.date_fin)]
    if d_filtre.empty:
        st.warning(f"Aucune vente enregistrée entre le {f.date_debut} et le {f.date_fin}.")
        st.stop()

    kpis_ventes(d_filtre, f)

    m = charger_ventes_mensuelles_pays()
    m_filtre = mois_chevauches(m, "sales_month", f.date_debut, f.date_fin) if not m.empty else m

    tab_vue, tab_pays, tab_produits, tab_retours = st.tabs(
        ["Vue générale", "Pays", "Produits", "Retours"])
    with tab_vue:
        onglet_vue_generale(d_filtre, m_filtre, f)
    with tab_pays:
        onglet_pays(m_filtre)
    with tab_produits:
        onglet_produits()
    with tab_retours:
        onglet_retours(f)


main()