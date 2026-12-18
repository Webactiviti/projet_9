#!/usr/bin/env python3
"""Génère des rapports PDF d'insights quotidiens à partir des exports JSON Spark.

Parcourt `output/kpis_json/date=YYYY-MM-DD/part-*.json` pour les dates
strictement antérieures à la date du jour, nettoie `output/html` avant chaque
date traitée, génère le HTML + graphiques, puis exporte le PDF dans
`output/rapport_pdf/rapport_insights_YYYY-MM-DD.pdf`.
"""

from __future__ import annotations

import base64
import io
import json
import os
import re
import shutil
from datetime import date, datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from weasyprint import HTML

# Configuration des répertoires
OUTPUT_BASE = Path(os.getenv("OUTPUT_BASE_DIR", "./output")).resolve()
INPUT_JSON_DIR = Path(os.getenv("OUTPUT_JSON_DIR", str(OUTPUT_BASE / "kpis_json"))).resolve()
HTML_DIR = OUTPUT_BASE / "html"
PDF_DIR = OUTPUT_BASE / "rapport_pdf"

DATE_DIR_RE = re.compile(r"^date=(\d{4}-\d{2}-\d{2})$")

PRIORITY_ORDER = ["urgente", "haute", "moyenne", "basse"]
PRIORITY_COLORS = {
    "urgente": "#c0392b",
    "haute": "#e67e22",
    "moyenne": "#2980b9",
    "basse": "#7f8c8d",
}


def ensure_directories() -> None:
    """Crée les répertoires de travail s'ils n'existent pas."""
    HTML_DIR.mkdir(parents=True, exist_ok=True)
    PDF_DIR.mkdir(parents=True, exist_ok=True)


def clear_html_dir() -> None:
    """Efface tout le contenu du répertoire `output/html`."""
    HTML_DIR.mkdir(parents=True, exist_ok=True)
    for item in HTML_DIR.iterdir():
        if item.is_dir():
            shutil.rmtree(item)
        else:
            item.unlink()


def load_partition_json(partition_dir: Path) -> pd.DataFrame:
    """Charge tous les fichiers JSON Lines d'une partition Spark en ignorant _SUCCESS et .crc."""
    records: list[dict] = []
    for json_file in sorted(partition_dir.glob("*.json")):
        if json_file.name.startswith(".") or json_file.name == "_SUCCESS":
            continue
        with json_file.open("r", encoding="utf-8") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line:
                    continue
                records.append(json.loads(line))

    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)
    for col in ("nb_tickets", "nb_clients_distincts", "sla_min_heures"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    for col in ("fenetre_debut", "fenetre_fin"):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=True)
    return df


def fig_to_base64(fig: plt.Figure) -> str:
    """Convertit une figure Matplotlib en image PNG encodée en base64."""
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=160, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    buf.seek(0)
    return base64.b64encode(buf.read()).decode("ascii")


def build_charts(df: pd.DataFrame) -> dict[str, str]:
    """Génère les graphiques PNG (base64) pour une journée."""
    charts: dict[str, str] = {}

    # 1. Volume de tickets par type de demande
    by_type = df.groupby("type_demande")["nb_tickets"].sum().sort_values(ascending=True)
    fig, ax = plt.subplots(figsize=(6.2, 3.2))
    by_type.plot(kind="barh", ax=ax, color="#1f4e79", edgecolor="none")
    ax.set_title("Tickets par type de demande", fontsize=11, fontweight="bold", color="#1b2631")
    ax.set_xlabel("Nombre de tickets")
    ax.set_ylabel("")
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    charts["by_type"] = fig_to_base64(fig)

    # 2. Répartition par priorité
    by_prio = df.groupby("priorite")["nb_tickets"].sum()
    ordered_labels = [p for p in PRIORITY_ORDER if p in by_prio.index] + [
        p for p in by_prio.index if p not in PRIORITY_ORDER
    ]
    ordered_vals = [by_prio[p] for p in ordered_labels]
    colors = [PRIORITY_COLORS.get(p, "#95a5a6") for p in ordered_labels]
    fig, ax = plt.subplots(figsize=(4.6, 3.2))
    ax.pie(
        ordered_vals,
        labels=[p.capitalize() for p in ordered_labels],
        colors=colors,
        autopct="%1.1f%%",
        startangle=140,
        wedgeprops={"width": 0.45, "edgecolor": "white"},
        textprops={"fontsize": 9},
    )
    ax.set_title("Répartition par priorité", fontsize=11, fontweight="bold", color="#1b2631")
    charts["by_prio"] = fig_to_base64(fig)

    # 3. Évolution par heure
    if "fenetre_debut" in df.columns and df["fenetre_debut"].notna().any():
        df_time = df.copy()
        df_time["heure"] = df_time["fenetre_debut"].dt.strftime("%H:%M")
        by_time = df_time.groupby("heure")["nb_tickets"].sum().sort_index()
        fig, ax = plt.subplots(figsize=(10.5, 2.8))
        ax.plot(by_time.index, by_time.values, marker="o", color="#1f4e79", linewidth=2)
        ax.fill_between(range(len(by_time)), by_time.values, alpha=0.12, color="#1f4e79")
        ax.set_xticks(range(len(by_time)))
        step = max(1, len(by_time) // 12)
        ax.set_xticklabels(
            [lbl if i % step == 0 else "" for i, lbl in enumerate(by_time.index)],
            rotation=35,
            ha="right",
            fontsize=8,
        )
        ax.set_title("Activité par créneau (UTC)", fontsize=11, fontweight="bold", color="#1b2631")
        ax.set_ylabel("Tickets")
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        charts["timeline"] = fig_to_base64(fig)

    return charts


def compute_insights(df: pd.DataFrame, target_date: str) -> tuple[dict, list[str]]:
    """Calcule les KPI globaux et génère des phrases d'insights."""
    total_tickets = int(df["nb_tickets"].sum())
    total_clients = int(df["nb_clients_distincts"].sum())
    min_sla = float(df["sla_min_heures"].min()) if not df.empty else 0.0

    critical_mask = df["priorite"].str.lower().isin(["haute", "urgente"])
    critical_tickets = int(df.loc[critical_mask, "nb_tickets"].sum())
    critical_pct = (critical_tickets / total_tickets * 100) if total_tickets else 0.0

    top_team_series = df.groupby("equipe_assignee")["nb_tickets"].sum().sort_values(ascending=False)
    top_team = top_team_series.index[0] if not top_team_series.empty else "N/A"
    top_team_count = int(top_team_series.iloc[0]) if not top_team_series.empty else 0
    top_team_pct = (top_team_count / total_tickets * 100) if total_tickets else 0.0

    top_type_series = df.groupby("type_demande")["nb_tickets"].sum().sort_values(ascending=False)
    top_type = top_type_series.index[0] if not top_type_series.empty else "N/A"

    kpis = {
        "date": target_date,
        "total_tickets": total_tickets,
        "total_clients": total_clients,
        "critical_tickets": critical_tickets,
        "critical_pct": critical_pct,
        "min_sla": min_sla,
        "top_team": top_team,
    }

    insights = [
        f"Le {target_date}, <strong>{total_tickets}</strong> tickets ont été traités (somme des fenêtres clients distincts : {total_clients}).",
        f"L'équipe <strong>{top_team}</strong> absorbe la plus forte charge avec <strong>{top_team_count}</strong> tickets ({top_team_pct:.1f}% du volume).",
        f"La catégorie dominante est <strong>{top_type}</strong>.",
        f"<strong>{critical_tickets}</strong> tickets ({critical_pct:.1f}%) relèvent d'une priorité haute ou urgente, avec un SLA minimum observé de <strong>{min_sla:.0f}h</strong>.",
    ]
    return kpis, insights


def render_html(kpis: dict, insights: list[str], df: pd.DataFrame, charts: dict[str, str]) -> str:
    """Construit le code HTML complet du rapport quotidien."""
    team_table = (
        df.groupby("equipe_assignee", as_index=False)
        .agg(
            tickets=("nb_tickets", "sum"),
            clients_approx=("nb_clients_distincts", "sum"),
            sla_min=("sla_min_heures", "min"),
        )
        .sort_values("tickets", ascending=False)
    )
    rows_html = "
".join(
        f"<tr>"
        f"<td>{r.equipe_assignee}</td>"
        f"<td class='num'>{int(r.tickets)}</td>"
        f"<td class='num'>{int(r.clients_approx)}</td>"
        f"<td class='num'>{int(r.sla_min)} h</td>"
        f"</tr>"
        for r in team_table.itertuples(index=False)
    )

    insights_html = "
".join(f"<li>{item}</li>" for item in insights)
    timeline_block = (
        f'<div class="chart-full"><img src="data:image/png;base64,{charts["timeline"]}" alt="Activité temporelle"/></div>'
        if "timeline" in charts
        else ""
    )
    generated_at = datetime.now().strftime("%d/%m/%Y à %H:%M")

    return f"""<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8"/>
<title>Rapport Insights Tickets — {kpis['date']}</title>
<style>
  @page {{ size: A4; margin: 16mm; }}
  body {{ font-family: "DejaVu Sans", Arial, sans-serif; color: #1b2631; margin: 0; font-size: 10pt; }}
  .header {{ background: #1f4e79; color: #ffffff; padding: 18px 22px; border-radius: 6px; margin-bottom: 16px; }}
  .header h1 {{ margin: 0 0 4px 0; font-size: 18pt; }}
  .header p {{ margin: 0; font-size: 9.5pt; opacity: 0.9; }}
  .kpi-grid {{ display: flex; gap: 10px; margin-bottom: 16px; }}
  .kpi-card {{ flex: 1; background: #f4f7fa; border-left: 4px solid #1f4e79; padding: 10px 12px; border-radius: 4px; }}
  .kpi-label {{ font-size: 8pt; color: #566573; text-transform: uppercase; letter-spacing: 0.4px; }}
  .kpi-value {{ font-size: 16pt; font-weight: bold; color: #1b2631; margin-top: 4px; }}
  .insights {{ background: #eef4f8; border: 1px solid #d4e2ec; border-radius: 6px; padding: 12px 16px; margin-bottom: 16px; }}
  .insights h2 {{ margin: 0 0 8px 0; font-size: 11.5pt; color: #1f4e79; }}
  .insights ul {{ margin: 0; padding-left: 18px; line-height: 1.5; }}
  .charts-row {{ display: flex; gap: 12px; align-items: center; margin-bottom: 14px; }}
  .charts-row img {{ max-width: 100%; height: auto; }}
  .chart-full img {{ width: 100%; height: auto; margin-bottom: 14px; }}
  table {{ width: 100%; border-collapse: collapse; margin-top: 6px; font-size: 9.5pt; }}
  th {{ background: #1f4e79; color: #fff; text-align: left; padding: 7px 9px; }}
  td {{ padding: 6px 9px; border-bottom: 1px solid #e5e8e8; }}
  tr:nth-child(even) td {{ background: #f8f9fa; }}
  .num {{ text-align: right; }}
  .footer {{ margin-top: 18px; font-size: 8pt; color: #7f8c8d; text-align: center; border-top: 1px solid #e5e8e8; padding-top: 6px; }}
</style>
</head>
<body>
  <div class="header">
    <h1>Rapport &amp; Insights — Tickets Clients</h1>
    <p>Journée analysée : <strong>{kpis['date']}</strong> &bull; Source : Spark Structured Streaming (JSON)</p>
  </div>

  <div class="kpi-grid">
    <div class="kpi-card">
      <div class="kpi-label">Total tickets</div>
      <div class="kpi-value">{kpis['total_tickets']}</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Critiques (Haute/Urg.)</div>
      <div class="kpi-value">{kpis['critical_pct']:.1f}%</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">SLA min observé</div>
      <div class="kpi-value">{kpis['min_sla']:.0f} h</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Équipe la plus sollicitée</div>
      <div class="kpi-value" style="font-size:10.5pt;">{kpis['top_team']}</div>
    </div>
  </div>

  <div class="insights">
    <h2>Points clés (Insights)</h2>
    <ul>{insights_html}</ul>
  </div>

  <div class="charts-row">
    <div style="flex:1.3;"><img src="data:image/png;base64,{charts['by_type']}" alt="Tickets par type"/></div>
    <div style="flex:1;"><img src="data:image/png;base64,{charts['by_prio']}" alt="Priorités"/></div>
  </div>

  {timeline_block}

  <h2 style="font-size:11.5pt; color:#1f4e79; margin: 8px 0 4px 0;">Synthèse par équipe assignée</h2>
  <table>
    <thead>
      <tr>
        <th>Équipe assignée</th>
        <th class="num">Tickets</th>
        <th class="num">Clients (somme fenêtres)</th>
        <th class="num">SLA min</th>
      </tr>
    </thead>
    <tbody>
      {rows_html}
    </tbody>
  </table>

  <div class="footer">
    Rapport généré automatiquement le {generated_at} &bull; Données consolidées de la journée complète {kpis['date']}
  </div>
</body>
</html>
"""


def main() -> None:
    ensure_directories()
    today_str = date.today().isoformat()

    if not INPUT_JSON_DIR.is_dir():
        print(f"Répertoire introuvable : {INPUT_JSON_DIR}")
        return

    generated_count = 0
    for entry in sorted(INPUT_JSON_DIR.iterdir()):
        if not entry.is_dir():
            continue
        match = DATE_DIR_RE.match(entry.name)
        if not match:
            continue

        partition_date = match.group(1)
        # On ignore la date du jour (données encore incomplètes)
        if partition_date >= today_str:
            print(f"[Ignoré] {partition_date} (date du jour ou future)")
            continue

        df = load_partition_json(entry)
        if df.empty:
            print(f"[Ignoré] {partition_date} (aucune donnée JSON)")
            continue

        # Nettoyage du répertoire output/html avant chaque génération
        clear_html_dir()

        charts = build_charts(df)
        kpis, insights = compute_insights(df, partition_date)
        html_content = render_html(kpis, insights, df, charts)

        html_path = HTML_DIR / f"rapport_insights_{partition_date}.html"
        html_path.write_text(html_content, encoding="utf-8")

        pdf_path = PDF_DIR / f"rapport_insights_{partition_date}.pdf"
        HTML(string=html_content).write_pdf(str(pdf_path))

        print(f"[OK] Rapport généré : {pdf_path}")
        generated_count += 1

    print(f"\nTerminé : {generated_count} rapport(s) PDF généré(s) dans {PDF_DIR}.")
    # nettoyage final
    clear_html_dir()
if __name__ == "__main__":
    main()
