"""
graph.py : génération automatique d'un graphe HTML/SVG coloré par statut (style Airflow)
à partir de la définition Python d'un DAG et de l'état d'un run.
"""
from __future__ import annotations

import html
from pathlib import Path
from typing import Any

from orchestrator.core import DAG

PALETTE: dict[str, dict[str, str]] = {
    "success":         {"fill": "#dcfce7", "stroke": "#16a34a", "text": "#14532d", "badge": "#16a34a", "label": "Succès"},
    "failed":          {"fill": "#fee2e2", "stroke": "#dc2626", "text": "#7f1d1d", "badge": "#dc2626", "label": "Échec"},
    "upstream_failed": {"fill": "#ffedd5", "stroke": "#ea580c", "text": "#7c2d12", "badge": "#ea580c", "label": "Amont en échec"},
    "skipped":         {"fill": "#f1f5f9", "stroke": "#64748b", "text": "#334155", "badge": "#64748b", "label": "Sautée"},
    "running":         {"fill": "#dbeafe", "stroke": "#2563eb", "text": "#1e3a8a", "badge": "#2563eb", "label": "En cours"},
    "up_for_retry":    {"fill": "#fef3c7", "stroke": "#d97706", "text": "#78350f", "badge": "#d97706", "label": "En attente retry"},
    "pending":         {"fill": "#ffffff", "stroke": "#94a3b8", "text": "#1e293b", "badge": "#94a3b8", "label": "En attente / Statique"},
}

BOX_W = 230
BOX_H = 66
COL_GAP = 86
ROW_GAP = 24
PAD_X = 36
PAD_Y = 32


def _compute_layout(dag: DAG) -> tuple[dict[str, tuple[int, int]], int, int]:
    """Calcule les positions (x, y) par couches topologiques."""
    ordre = dag.order()
    niveaux: dict[str, int] = {}
    colonnes: dict[int, list[str]] = {}

    for nom in ordre:
        t = dag.tasks[nom]
        niv = 0 if not t.upstream else 1 + max(niveaux[u] for u in t.upstream)
        niveaux[nom] = niv
        colonnes.setdefault(niv, []).append(nom)

    if not colonnes:
        return {}, 400, 140

    max_lignes = max(len(taches) for taches in colonnes.values())
    nb_cols = max(colonnes) + 1
    hauteur_contenu = max_lignes * BOX_H + (max_lignes - 1) * ROW_GAP
    largeur_totale = 2 * PAD_X + nb_cols * BOX_W + (nb_cols - 1) * COL_GAP
    hauteur_totale = 2 * PAD_Y + hauteur_contenu

    positions: dict[str, tuple[int, int]] = {}
    for col, taches in colonnes.items():
        h_col = len(taches) * BOX_H + (len(taches) - 1) * ROW_GAP
        y_depart = PAD_Y + (hauteur_contenu - h_col) // 2
        x = PAD_X + col * (BOX_W + COL_GAP)
        for idx, nom in enumerate(taches):
            positions[nom] = (x, y_depart + idx * (BOX_H + ROW_GAP))

    return positions, largeur_totale, hauteur_totale


def _style_for(state: str | None) -> dict[str, str]:
    return PALETTE.get(state or "pending", PALETTE["pending"])


def render_dag_html(
    dag: DAG,
    run: dict[str, Any] | None = None,
    task_states: dict[str, dict[str, Any]] | None = None,
) -> str:
    """Construit une page HTML autonome contenant le graphe SVG coloré et le détail des tâches."""
    dag.validate()
    etats = task_states or {}
    positions, svg_w, svg_h = _compute_layout(dag)
    ordre = dag.order()

    arretes_svg: list[str] = []
    for nom in ordre:
        t = dag.tasks[nom]
        x2, y2 = positions[nom]
        cy2 = y2 + BOX_H // 2
        etat_aval = etats.get(nom, {}).get("state")
        est_sautee = etat_aval == "skipped"
        stroke = "#94a3b8" if est_sautee else "#475569"
        dash = ' stroke-dasharray="5,4"' if est_sautee else ""
        marker = "url(#arrow-muted)" if est_sautee else "url(#arrow)"
        for amont in t.upstream:
            x1, y1 = positions[amont]
            sx1 = x1 + BOX_W
            cy1 = y1 + BOX_H // 2
            dx = max(40, (x2 - sx1) // 2)
            arretes_svg.append(
                f'<path d="M {sx1} {cy1} C {sx1 + dx} {cy1}, {x2 - dx} {cy2}, {x2} {cy2}" '
                f'fill="none" stroke="{stroke}" stroke-width="2"{dash} marker-end="{marker}" />'
            )

    noeuds_svg: list[str] = []
    lignes_table: list[str] = []
    for nom in ordre:
        t = dag.tasks[nom]
        x, y = positions[nom]
        info = etats.get(nom, {})
        etat = info.get("state") or ("pending" if run else None)
        st = _style_for(etat)
        essais = info.get("try_number") or 0
        erreur = info.get("error") or ""

        tags: list[str] = []
        if t.branch:
            tags.append("branch")
        if t.trigger_rule != "all_success":
            tags.append(t.trigger_rule)
        if t.retries:
            tags.append(f"retries={t.retries}")
        meta = " · ".join(tags) if tags else "standard"

        statut_txt = etat if etat else "statique"
        if essais:
            statut_txt = f"{statut_txt} (×{essais})"

        tooltip = f"{nom} — {statut_txt}"
        if erreur:
            tooltip += f"\nErreur : {erreur}"

        titre_affiche = nom if len(nom) <= 24 else nom[:22] + "…"
        meta_affiche = meta if len(meta) <= 28 else meta[:26] + "…"

        noeuds_svg.append(
            f'<g class="node">'
            f'<title>{html.escape(tooltip)}</title>'
            f'<rect x="{x}" y="{y}" width="{BOX_W}" height="{BOX_H}" rx="10" '
            f'fill="{st["fill"]}" stroke="{st["stroke"]}" stroke-width="2.2" />'
            f'<rect x="{x}" y="{y}" width="8" height="{BOX_H}" rx="4" fill="{st["badge"]}" />'
            f'<text x="{x + 18}" y="{y + 24}" font-size="13.5" font-weight="700" fill="{st["text"]}">'
            f'{html.escape(titre_affiche)}</text>'
            f'<text x="{x + 18}" y="{y + 42}" font-size="11.5" font-weight="600" fill="{st["badge"]}">'
            f'{html.escape(statut_txt)}</text>'
            f'<text x="{x + 18}" y="{y + 57}" font-size="10.5" fill="#475569">'
            f'{html.escape(meta_affiche)}</text>'
            f'</g>'
        )

        lignes_table.append(
            f"<tr>"
            f"<td><code>{html.escape(nom)}</code></td>"
            f"<td><span class=\"pill\" style=\"background:{st['fill']};color:{st['text']};border-color:{st['stroke']}\">"
            f"{html.escape(etat or 'statique')}</span></td>"
            f"<td>{essais or '-'}</td>"
            f"<td>{html.escape(meta)}</td>"
            f"<td class=\"err\">{html.escape(erreur[:160])}</td>"
            f"</tr>"
        )

    legende_items = "".join(
        f'<span class="legend-item">'
        f'<span class="dot" style="background:{cfg["fill"]};border-color:{cfg["stroke"]}"></span>'
        f'{html.escape(cfg["label"])} ({html.escape(cle)})</span>'
        for cle, cfg in PALETTE.items()
    )

    badges_meta: list[str] = [f"Tâches : <b>{len(dag.tasks)}</b>"]
    if dag.schedule:
        badges_meta.append(f"Planning : <code>{html.escape(dag.schedule)}</code>")
    if dag.emits:
        badges_meta.append(f"Émet : <code>{html.escape(', '.join(dag.emits))}</code>")
    if dag.subscribes:
        badges_meta.append(f"Écoute : <code>{html.escape(', '.join(dag.subscribes))}</code>")
    if run:
        run_st = _style_for(run.get("state"))
        badges_meta.append(f"Date logique : <code>{html.escape(str(run.get('run_date', '')))}</code>")
        badges_meta.append(
            f'Run : <code>{html.escape(str(run.get("run_id", "")))}</code> '
            f'<span class="pill" style="background:{run_st["fill"]};color:{run_st["text"]};border-color:{run_st["stroke"]}">'
            f'{html.escape(str(run.get("state", "")))}</span>'
        )

    return f"""<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="utf-8" />
  <title>DAG {html.escape(dag.dag_id)}</title>
  <style>
    body {{ font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; margin: 24px; background: #f8fafc; color: #0f172a; }}
    .card {{ background: #ffffff; border: 1px solid #e2e8f0; border-radius: 12px; padding: 20px; margin-bottom: 18px; box-shadow: 0 1px 3px rgba(15,23,42,.06); }}
    h1 {{ margin: 0 0 10px 0; font-size: 22px; }}
    .meta {{ display: flex; flex-wrap: wrap; gap: 14px; font-size: 13.5px; color: #334155; align-items: center; }}
    .legend {{ display: flex; flex-wrap: wrap; gap: 12px; margin-top: 14px; font-size: 12.5px; }}
    .legend-item {{ display: inline-flex; align-items: center; gap: 6px; }}
    .dot {{ width: 14px; height: 14px; border-radius: 4px; border: 2px solid; display: inline-block; }}
    .svg-wrap {{ overflow-x: auto; }}
    .pill {{ display: inline-block; padding: 2px 8px; border-radius: 999px; border: 1.5px solid; font-size: 12px; font-weight: 600; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
    th, td {{ text-align: left; padding: 8px 10px; border-bottom: 1px solid #e2e8f0; }}
    th {{ background: #f1f5f9; font-weight: 600; }}
    td.err {{ color: #b91c1c; font-family: monospace; font-size: 12px; }}
    code {{ background: #f1f5f9; padding: 2px 5px; border-radius: 4px; font-size: 12.5px; }}
  </style>
</head>
<body>
  <div class="card">
    <h1>DAG : <code>{html.escape(dag.dag_id)}</code></h1>
    <div class="meta">{" | ".join(badges_meta)}</div>
    <div class="legend">{legende_items}</div>
  </div>
  <div class="card svg-wrap">
    <svg width="{svg_w}" height="{svg_h}" viewBox="0 0 {svg_w} {svg_h}" xmlns="http://www.w3.org/2000/svg">
      <defs>
        <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
          <path d="M 0 1 L 10 5 L 0 9 z" fill="#475569" />
        </marker>
        <marker id="arrow-muted" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
          <path d="M 0 1 L 10 5 L 0 9 z" fill="#94a3b8" />
        </marker>
      </defs>
      {"".join(arretes_svg)}
      {"".join(noeuds_svg)}
    </svg>
  </div>
  <div class="card">
    <table>
      <thead>
        <tr><th>Tâche</th><th>Statut</th><th>Tentatives</th><th>Configuration</th><th>Erreur</th></tr>
      </thead>
      <tbody>
        {"".join(lignes_table)}
      </tbody>
    </table>
  </div>
</body>
</html>
"""


def write_dag_graph(
    dag: DAG,
    output_path: str | Path,
    run: dict[str, Any] | None = None,
    task_states: dict[str, dict[str, Any]] | None = None,
) -> Path:
    """Écrit le graphe HTML/SVG sur disque et retourne son chemin."""
    chemin = Path(output_path)
    chemin.parent.mkdir(parents=True, exist_ok=True)
    chemin.write_text(render_dag_html(dag, run=run, task_states=task_states), encoding="utf-8")
    return chemin
