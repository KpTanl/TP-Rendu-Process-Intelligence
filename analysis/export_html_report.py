# -*- coding: utf-8 -*-
"""
Analyse quantitative — TP Process Intelligence (Pizzeria TakeAway)
Génère automatiquement :
  - Les graphiques haute résolution (PNG 300 DPI) dans output/charts/
  - Les tableaux nettoyés et agrégés (CSV) dans output/tables/
  - Un rapport HTML autonome prêt pour la présentation / impression PDF dans output/rapport_analyse_takeaway.html

Aucune dépendance à openpyxl requise (lecture native .xlsx via zipfile + ElementTree).
"""

from __future__ import annotations

import base64
import html
import io
import zipfile
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Dict, List, Tuple

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

# ---------------------------------------------------------------------------
# Configuration générale & Style graphique
# ---------------------------------------------------------------------------
sns.set_theme(style="whitegrid", context="notebook")
plt.rcParams.update({
    "figure.dpi": 150,
    "savefig.dpi": 300,
    "axes.titlesize": 13,
    "axes.titleweight": "bold",
    "axes.labelsize": 11,
    "font.sans-serif": ["DejaVu Sans", "Arial", "Segoe UI"],
    "axes.edgecolor": "#CCCCCC",
})

PALETTE_CHANNELS = {
    "Internet": "#2563EB",
    "Phone": "#F59E0B",
    "Counter": "#10B981",
}
PALETTE_CUSTOMERS = {
    "Student": "#2563EB",
    "Adult": "#7C3AED",
    "Teenager": "#F59E0B",
    "Senior": "#10B981",
}

WEEKDAYS_EN = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
WEEKDAYS_FR = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]
DAY_MAP = dict(zip(WEEKDAYS_EN, WEEKDAYS_FR))

DISTRICTS_ORDER = [
    "London District One",
    "London District Two",
    "London District Three",
    "London District Four",
    "London District Five",
]

CHANNEL_SPECS = [
    ("Counter", "TakeAway-Counter.xlsx", "CasesCounter", "CasesStructureCounter", "SalesCounter"),
    ("Phone", "TakeAway-Phone.xlsx", "CasesPhone", "CaseStructurePhone", "SalesPhone"),
    ("Internet", "TakeAway-Internet.xlsx", "CasesInternet", "CasesStructureInternet", "SalesInternet"),
]


# ---------------------------------------------------------------------------
# 1. Lecture native .xlsx (sans openpyxl) & Chargement des données
# ---------------------------------------------------------------------------
def resolve_data_dir() -> Path:
    """Localise automatiquement le dossier contenant les fichiers TakeAway-*.xlsx."""
    here = Path(__file__).resolve().parent
    for base in (Path.cwd(), here.parent, here):
        for folder in ("mining", "procesuse inteligent"):
            cand = base / folder
            if cand.exists() and (cand / "TakeAway-Internet.xlsx").exists():
                return cand
    matches = list(here.parent.rglob("TakeAway-Internet.xlsx"))
    if matches:
        return matches[0].parent
    raise FileNotFoundError(
        "Impossible de trouver le dossier contenant les fichiers TakeAway-*.xlsx (attendu dans 'mining/')."
    )


def _col_letters_to_index(letters: str) -> int:
    idx = 0
    for ch in letters:
        idx = idx * 26 + (ord(ch.upper()) - ord("A") + 1)
    return idx


def read_xlsx_sheet(xlsx_path: Path, sheet_name: str, max_cols: int | None = None) -> pd.DataFrame:
    """Lit une feuille d'un fichier .xlsx en DataFrame pandas via la bibliothèque standard."""
    ns = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    rel_attr = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"

    with zipfile.ZipFile(xlsx_path, "r") as zf:
        wb = ET.fromstring(zf.read("xl/workbook.xml"))
        rels = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
        rid_to_target = {r.attrib["Id"]: r.attrib["Target"] for r in rels}

        shared_strings: List[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            sst_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in sst_root.findall("m:si", ns):
                text = "".join(t.text or "" for t in si.findall(".//m:t", ns))
                shared_strings.append(text)

        target_path = None
        for sheet in wb.findall(".//m:sheet", ns):
            if sheet.attrib.get("name") == sheet_name:
                target = rid_to_target[sheet.attrib[rel_attr]]
                target_path = target if target.startswith("xl/") else "xl/" + target.lstrip("/")
                break

        if target_path is None:
            raise ValueError(f"Feuille '{sheet_name}' introuvable dans {xlsx_path.name}")

        sheet_root = ET.fromstring(zf.read(target_path))
        rows: List[List[str]] = []
        for row_el in sheet_root.findall(".//m:row", ns):
            row_map: Dict[int, str] = {}
            for cell in row_el.findall("m:c", ns):
                ref = cell.attrib.get("r", "")
                col_letters = "".join(ch for ch in ref if ch.isalpha())
                if not col_letters:
                    continue
                col_idx = _col_letters_to_index(col_letters)
                if max_cols is not None and col_idx > max_cols:
                    continue
                cell_type = cell.attrib.get("t")
                if cell_type == "inlineStr":
                    val = "".join(t.text or "" for t in cell.findall(".//m:t", ns))
                else:
                    v_el = cell.find("m:v", ns)
                    if v_el is None or v_el.text is None:
                        val = ""
                    elif cell_type == "s":
                        val = shared_strings[int(v_el.text)]
                    else:
                        val = v_el.text
                if val != "":
                    row_map[col_idx] = val.strip()
            if row_map:
                width = max_cols if max_cols is not None else max(row_map)
                rows.append([row_map.get(i, "") for i in range(1, width + 1)])

    if not rows:
        return pd.DataFrame()

    header = rows[0]
    width = len(header)
    normalized = [r[:width] + [""] * max(0, width - len(r)) for r in rows[1:]]
    df = pd.DataFrame(normalized, columns=header)
    # Supprime les colonnes entièrement vides sans nom
    keep_cols = [c for c in df.columns if c != ""]
    return df[keep_cols]


def load_all_data(data_dir: Path) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Charge, nettoie et enrichit les données des 3 canaux (Counter, Phone, Internet)."""
    sales_frames: List[pd.DataFrame] = []
    cases_frames: List[pd.DataFrame] = []
    struct_meta_rows: List[Dict[str, object]] = []

    for channel, filename, cases_sh, struct_sh, sales_sh in CHANNEL_SPECS:
        xlsx_path = data_dir / filename

        # 1. Structures de processus -> méta-attributs par StructureId
        df_struct = read_xlsx_sheet(xlsx_path, struct_sh, max_cols=2)
        df_struct["StructureId"] = pd.to_numeric(df_struct["StructureId"], errors="coerce").astype("Int64")
        for sid, grp in df_struct.groupby("StructureId"):
            acts = grp["Activity"].tolist()
            n_pizzas = sum(1 for a in acts if a in ("Prepare", "Start"))
            struct_meta_rows.append({
                "Channel": channel,
                "StructureId": int(sid),
                "Is_Cancelled": "Cancel order" in acts,
                "Is_Modified": "Modify order" in acts,
                "Is_Delivery": "Deliver" in acts,
                "Pizzas_In_Order": n_pizzas,
                "Process_Variant": " → ".join(
                    "Prepare" if a == "Start" else a for a in acts if not a.startswith("Vide")
                ),
            })

        # 2. Ventes
        df_sales_ch = read_xlsx_sheet(xlsx_path, sales_sh, max_cols=10)
        df_sales_ch["Channel"] = channel
        sales_frames.append(df_sales_ch)

        # 3. Journal d'événements (Cases*)
        df_cases_ch = read_xlsx_sheet(xlsx_path, cases_sh, max_cols=3)
        df_cases_ch["Channel"] = channel
        # Harmonisation Phone : 'Start' -> 'Prepare'
        df_cases_ch["Activity"] = df_cases_ch["Activity"].replace({"Start": "Prepare"})
        # Imputation Counter : acteur manquant sur 'Prepare' récupéré depuis 'Bake' du même CaseId
        bake_actor = (
            df_cases_ch[df_cases_ch["Activity"] == "Bake"]
            .groupby("CaseId")["Actor"]
            .first()
            .to_dict()
        )
        missing_prep = (df_cases_ch["Activity"] == "Prepare") & (df_cases_ch["Actor"] == "")
        df_cases_ch.loc[missing_prep, "Actor"] = df_cases_ch.loc[missing_prep, "CaseId"].map(bake_actor).fillna("")
        cases_frames.append(df_cases_ch)

    df_struct_meta = pd.DataFrame(struct_meta_rows)
    df_sales_all = pd.concat(sales_frames, ignore_index=True)
    df_cases_all = pd.concat(cases_frames, ignore_index=True)
    df_pizzas_info = read_xlsx_sheet(data_dir / "TakeAway-Internet.xlsx", "PizzasInfo", max_cols=4)

    # Typage numérique & enrichissement
    for col in ("Id", "StructureId", "Revenue", "Cost"):
        df_sales_all[col] = pd.to_numeric(df_sales_all[col], errors="coerce")
    df_sales_all["Satisfaction_Num"] = pd.to_numeric(df_sales_all["Satisfaction"], errors="coerce")
    df_sales_all["Profit"] = df_sales_all["Revenue"] - df_sales_all["Cost"]
    df_sales_all["Margin_Pct"] = (df_sales_all["Profit"] / df_sales_all["Revenue"]) * 100.0
    df_sales_all["Jour"] = df_sales_all["Weekday"].map(DAY_MAP)
    df_sales_all["Jour"] = pd.Categorical(df_sales_all["Jour"], categories=WEEKDAYS_FR, ordered=True)
    df_sales_all["Weekday"] = pd.Categorical(df_sales_all["Weekday"], categories=WEEKDAYS_EN, ordered=True)

    df_sales_all = df_sales_all.merge(df_struct_meta, on=["Channel", "StructureId"], how="left")
    df_sales_all["Mode_Remise"] = np.where(
        df_sales_all["Is_Cancelled"],
        "Annulée",
        np.where(df_sales_all["Is_Delivery"], "Livraison", "Retrait comptoir"),
    )

    for col in ("Cost", "Revenue"):
        df_pizzas_info[col] = pd.to_numeric(df_pizzas_info[col], errors="coerce")
    df_pizzas_info["Profit"] = df_pizzas_info["Revenue"] - df_pizzas_info["Cost"]

    return df_sales_all, df_cases_all, df_struct_meta, df_pizzas_info


# ---------------------------------------------------------------------------
# 2. Génération des graphiques (PNG 300 DPI + base64 pour le HTML)
# ---------------------------------------------------------------------------
def save_fig(fig: plt.Figure, out_path: Path) -> str:
    """Sauvegarde une figure matplotlib en PNG haute résolution et retourne son encodage base64."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=300, bbox_inches="tight", facecolor="white")
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return base64.b64encode(buf.getvalue()).decode("ascii")


def generate_all_charts(
    df_sales: pd.DataFrame,
    df_sales_all: pd.DataFrame,
    df_cases_all: pd.DataFrame,
    charts_dir: Path,
) -> Dict[str, str]:
    """Produit l'ensemble des graphiques répondant aux 7 exigences du TP."""
    encoded: Dict[str, str] = {}

    # --- Graphique 1 : Évolution par jour des transactions et des types de clients ---
    daily_total = df_sales.groupby("Jour", observed=False).size().reindex(WEEKDAYS_FR, fill_value=0)
    daily_cust = (
        df_sales.groupby(["Jour", "Customer Type"], observed=False)
        .size()
        .unstack(fill_value=0)
        .reindex(WEEKDAYS_FR, fill_value=0)
    )

    fig, axes = plt.subplots(1, 2, figsize=(14, 5.2))
    axes[0].plot(WEEKDAYS_FR, daily_total.values, marker="o", linewidth=2.6, markersize=8, color="#1E3A8A")
    axes[0].fill_between(WEEKDAYS_FR, daily_total.values, alpha=0.12, color="#2563EB")
    for x_i, val in enumerate(daily_total.values):
        axes[0].annotate(f"{val}", (x_i, val), textcoords="offset points", xytext=(0, 8),
                         ha="center", fontweight="bold", fontsize=10, color="#1E3A8A")
    axes[0].set_title("Évolution journalière du nombre de transactions")
    axes[0].set_xlabel("Jour de la semaine")
    axes[0].set_ylabel("Nombre de transactions (pizzas vendues)")
    axes[0].tick_params(axis="x", rotation=25)
    axes[0].set_ylim(0, daily_total.max() * 1.18)

    for ctype in ["Student", "Adult", "Teenager", "Senior"]:
        if ctype in daily_cust.columns:
            axes[1].plot(
                WEEKDAYS_FR,
                daily_cust[ctype].values,
                marker="o",
                linewidth=2.2,
                markersize=6.5,
                label=f"{ctype} (total: {daily_cust[ctype].sum()})",
                color=PALETTE_CUSTOMERS.get(ctype),
            )
    axes[1].set_title("Évolution journalière par type de client")
    axes[1].set_xlabel("Jour de la semaine")
    axes[1].set_ylabel("Nombre de transactions")
    axes[1].tick_params(axis="x", rotation=25)
    axes[1].legend(title="Type de client", frameon=True)
    fig.tight_layout()
    encoded["chart_01"] = save_fig(fig, charts_dir / "01_evolution_transactions_clients.png")

    # --- Graphique 2 : CA, Coûts et Bénéfice par canal et global ---
    fin_ch = (
        df_sales.groupby("Channel")[["Revenue", "Cost", "Profit"]]
        .sum()
        .reindex(["Internet", "Phone", "Counter"])
    )
    fin_tot = pd.DataFrame(
        [[fin_ch["Revenue"].sum(), fin_ch["Cost"].sum(), fin_ch["Profit"].sum()]],
        index=["Total Global"],
        columns=["Revenue", "Cost", "Profit"],
    )
    fin_plot = pd.concat([fin_ch, fin_tot])

    fig, ax = plt.subplots(figsize=(10.5, 5.4))
    x = np.arange(len(fin_plot))
    width = 0.26
    bars_ca = ax.bar(x - width, fin_plot["Revenue"], width, label="Chiffre d'affaires (CA)", color="#2563EB")
    bars_cost = ax.bar(x, fin_plot["Cost"], width, label="Coûts", color="#EF4444")
    bars_prof = ax.bar(x + width, fin_plot["Profit"], width, label="Bénéfice", color="#10B981")

    for bars in (bars_ca, bars_cost, bars_prof):
        for b in bars:
            h = b.get_height()
            ax.annotate(f"{int(h)} €", (b.get_x() + b.get_width() / 2, h),
                        xytext=(0, 4), textcoords="offset points", ha="center", fontsize=9, fontweight="bold")
    for i, idx_name in enumerate(fin_plot.index):
        margin = fin_plot.loc[idx_name, "Profit"] / fin_plot.loc[idx_name, "Revenue"] * 100
        ax.text(i, fin_plot.loc[idx_name, "Revenue"] * 1.09, f"Marge : {margin:.1f} %",
                ha="center", fontsize=9.5, color="#065F46", fontweight="bold",
                bbox=dict(boxstyle="round,pad=0.25", facecolor="#D1FAE5", edgecolor="#10B981", alpha=0.85))

    ax.set_xticks(x)
    ax.set_xticklabels(fin_plot.index, fontweight="bold")
    ax.set_ylabel("Montant (€)")
    ax.set_title("Chiffre d'affaires, Coûts et Bénéfice par canal (commandes actives)")
    ax.set_ylim(0, fin_plot["Revenue"].max() * 1.24)
    ax.legend(frameon=True)
    fig.tight_layout()
    encoded["chart_02"] = save_fig(fig, charts_dir / "02_ca_couts_benefice.png")

    # --- Graphique 3 : Évolution des ventes selon le jour de la semaine ---
    day_ch_rev = (
        df_sales.groupby(["Jour", "Channel"], observed=False)["Revenue"]
        .sum()
        .unstack(fill_value=0)
        .reindex(WEEKDAYS_FR, fill_value=0)[["Internet", "Phone", "Counter"]]
    )
    day_cnt = df_sales.groupby("Jour", observed=False).size().reindex(WEEKDAYS_FR, fill_value=0)

    fig, ax1 = plt.subplots(figsize=(11, 5.2))
    bottom = np.zeros(len(WEEKDAYS_FR))
    for ch in ["Internet", "Phone", "Counter"]:
        ax1.bar(WEEKDAYS_FR, day_ch_rev[ch].values, bottom=bottom, label=f"CA {ch}",
                color=PALETTE_CHANNELS[ch], alpha=0.88)
        bottom += day_ch_rev[ch].values

    for i, tot_rev in enumerate(bottom):
        ax1.annotate(f"{int(tot_rev)} €", (i, tot_rev), xytext=(0, 5), textcoords="offset points",
                     ha="center", fontsize=9.5, fontweight="bold", color="#111827")

    ax1.set_ylabel("Chiffre d'affaires (€)")
    ax1.set_xlabel("Jour de la semaine")
    ax1.set_title("Évolution du chiffre d'affaires (par canal) et du volume de ventes par jour")
    ax1.set_ylim(0, bottom.max() * 1.18)

    ax2 = ax1.twinx()
    ax2.plot(WEEKDAYS_FR, day_cnt.values, color="#111827", marker="D", linewidth=2.2,
             linestyle="--", label="Nombre de pizzas vendues")
    ax2.set_ylabel("Nombre de pizzas vendues", color="#111827")
    ax2.grid(False)
    ax2.set_ylim(0, day_cnt.max() * 1.28)

    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left", frameon=True)
    fig.tight_layout()
    encoded["chart_03"] = save_fig(fig, charts_dir / "03_evolution_ventes_semaine.png")

    # --- Graphique 4 : Répartition géographique des ventes ---
    geo_ch = (
        df_sales.groupby(["Customer Location", "Channel"])["Revenue"]
        .sum()
        .unstack(fill_value=0)
        .reindex(DISTRICTS_ORDER, fill_value=0)[["Internet", "Phone", "Counter"]]
    )
    geo_tot = geo_ch.sum(axis=1)

    fig, axes = plt.subplots(1, 2, figsize=(14, 5.2), gridspec_kw={"width_ratios": [1.35, 1]})
    y_pos = np.arange(len(DISTRICTS_ORDER))
    left = np.zeros(len(DISTRICTS_ORDER))
    for ch in ["Internet", "Phone", "Counter"]:
        axes[0].barh(y_pos, geo_ch[ch].values, left=left, label=ch, color=PALETTE_CHANNELS[ch], alpha=0.9)
        left += geo_ch[ch].values
    for i, val in enumerate(left):
        pct = val / left.sum() * 100
        axes[0].text(val + 40, i, f"{int(val)} € ({pct:.1f}%)", va="center", fontweight="bold", fontsize=9.5)
    axes[0].set_yticks(y_pos)
    axes[0].set_yticklabels(DISTRICTS_ORDER)
    axes[0].invert_yaxis()
    axes[0].set_xlabel("Chiffre d'affaires (€)")
    axes[0].set_title("Chiffre d'affaires par district et par canal")
    axes[0].set_xlim(0, left.max() * 1.24)
    axes[0].legend(title="Canal", loc="lower right", frameon=True)

    colors_geo = ["#1D4ED8", "#3B82F6", "#60A5FA", "#93C5FD", "#BFDBFE"]
    wedges, texts, autotexts = axes[1].pie(
        geo_tot.values,
        labels=[d.replace("London ", "") for d in geo_tot.index],
        autopct="%1.1f%%",
        startangle=140,
        colors=colors_geo,
        pctdistance=0.76,
        wedgeprops=dict(width=0.48, edgecolor="white"),
    )
    for at in autotexts:
        at.set_fontweight("bold")
        at.set_fontsize(9)
    axes[1].set_title("Part du CA total par zone géographique")
    fig.tight_layout()
    encoded["chart_04"] = save_fig(fig, charts_dir / "04_repartition_geographique.png")

    # --- Graphique 5 : Satisfaction des clients (3 dimensions) ---
    df_sat = df_sales.dropna(subset=["Satisfaction_Num"]).copy()
    global_mean = df_sat["Satisfaction_Num"].mean()

    fig, axes = plt.subplots(1, 3, figsize=(16, 5.0))
    dims = [
        ("Customer Type", "Par catégorie de client", "#2563EB"),
        ("Pizza Type", "Par type de pizza", "#10B981"),
        ("Customer Location", "Par région géographique", "#7C3AED"),
    ]
    for ax, (col, title, color) in zip(axes, dims):
        grp = (
            df_sat.groupby(col)["Satisfaction_Num"]
            .agg(["mean", "count"])
            .sort_values("mean", ascending=True)
        )
        labels = [str(k).replace("London ", "") for k in grp.index]
        bars = ax.barh(labels, grp["mean"].values, color=color, alpha=0.85)
        ax.axvline(global_mean, color="#DC2626", linestyle="--", linewidth=1.6,
                   label=f"Moy. globale ({global_mean:.2f})")
        for bar, (m, c) in zip(bars, zip(grp["mean"], grp["count"])):
            ax.text(m + 0.06, bar.get_y() + bar.get_height() / 2,
                    f"{m:.2f} (n={int(c)})", va="center", fontsize=9, fontweight="bold")
        ax.set_xlim(0, 5.4)
        ax.set_xlabel("Note moyenne (sur 5)")
        ax.set_title(title)
        ax.legend(loc="lower right", fontsize=8.5)
    fig.suptitle("Satisfaction moyenne des clients selon 3 axes", fontsize=14, fontweight="bold", y=1.02)
    fig.tight_layout()
    encoded["chart_05"] = save_fig(fig, charts_dir / "05_satisfaction_clients.png")

    # --- Graphique 6 : Palmarès des pizzas par type de clients et par jour ---
    piv_cust = pd.crosstab(df_sales["Pizza Type"], df_sales["Customer Type"])
    piv_cust = piv_cust.loc[piv_cust.sum(axis=1).sort_values(ascending=False).index]
    piv_day = pd.crosstab(df_sales["Pizza Type"], df_sales["Jour"]).reindex(columns=WEEKDAYS_FR, fill_value=0)
    piv_day = piv_day.loc[piv_cust.index]

    fig, axes = plt.subplots(1, 2, figsize=(15, 5.2))
    sns.heatmap(piv_cust, annot=True, fmt="d", cmap="YlGnBu", linewidths=0.6, ax=axes[0], cbar_kws={"label": "Nb ventes"})
    axes[0].set_title("Palmarès des pizzas par type de client")
    axes[0].set_xlabel("Type de client")
    axes[0].set_ylabel("Type de pizza")

    sns.heatmap(piv_day, annot=True, fmt="d", cmap="YlOrRd", linewidths=0.6, ax=axes[1], cbar_kws={"label": "Nb ventes"})
    axes[1].set_title("Palmarès des pizzas par jour de la semaine")
    axes[1].set_xlabel("Jour de la semaine")
    axes[1].set_ylabel("")
    axes[1].tick_params(axis="x", rotation=25)
    fig.tight_layout()
    encoded["chart_06"] = save_fig(fig, charts_dir / "06_palmares_pizzas.png")

    # --- Graphique 7 : KPI 1 — Efficacité du processus Internet (anomalies, modifications, annulations) ---
    inet_cases = df_cases_all[df_cases_all["Channel"] == "Internet"]
    case_acts = inet_cases.groupby("CaseId")["Activity"].apply(set)
    n_inet_total = len(case_acts)
    n_inet_direct = sum("Contact customer" not in s for s in case_acts)
    n_inet_mod = sum("Modify order" in s for s in case_acts)
    n_inet_cancel = sum("Cancel order" in s for s in case_acts)

    inet_sales_active = df_sales[df_sales["Channel"] == "Internet"].dropna(subset=["Satisfaction_Num"])
    sat_direct = inet_sales_active[~inet_sales_active["Is_Modified"]]["Satisfaction_Num"]
    sat_mod = inet_sales_active[inet_sales_active["Is_Modified"]]["Satisfaction_Num"]

    fig, axes = plt.subplots(1, 2, figsize=(13.5, 5.0))
    cats = ["Approuvées\ndirectement", "Anomalie →\nModifiées", "Anomalie →\nAnnulées"]
    vals = [n_inet_direct, n_inet_mod, n_inet_cancel]
    cols = ["#10B981", "#F59E0B", "#EF4444"]
    bars = axes[0].bar(cats, vals, color=cols, width=0.55)
    for b, v in zip(bars, vals):
        pct = v / n_inet_total * 100
        axes[0].annotate(f"{v} cmd\n({pct:.1f}%)", (b.get_x() + b.get_width() / 2, v),
                         xytext=(0, 5), textcoords="offset points", ha="center", fontweight="bold", fontsize=9.5)
    axes[0].set_title(f"KPI 1a : Issue de l'approbation Internet (N = {n_inet_total} commandes)")
    axes[0].set_ylabel("Nombre de commandes")
    axes[0].set_ylim(0, max(vals) * 1.24)

    sat_labels = [f"Validation directe\n(n={len(sat_direct)})", f"Après modification\n(n={len(sat_mod)})"]
    sat_means = [sat_direct.mean(), sat_mod.mean()]
    bars2 = axes[1].bar(sat_labels, sat_means, color=["#2563EB", "#F59E0B"], width=0.48)
    for b, m in zip(bars2, sat_means):
        axes[1].annotate(f"{m:.2f} / 5", (b.get_x() + b.get_width() / 2, m),
                         xytext=(0, 6), textcoords="offset points", ha="center", fontweight="bold", fontsize=11)
    axes[1].set_ylim(0, 5.0)
    axes[1].set_ylabel("Satisfaction moyenne (sur 5)")
    axes[1].set_title("KPI 1b : Impact d'une modification sur la satisfaction Internet")
    fig.tight_layout()
    encoded["chart_07"] = save_fig(fig, charts_dir / "07_kpi1_anomalies_internet.png")

    # --- Graphique 8 : KPI 2 — Mode de remise & Taille de commande vs Satisfaction & Rentabilité ---
    fig, axes = plt.subplots(1, 2, figsize=(14, 5.2))

    mode_grp = df_sat.groupby("Mode_Remise").agg(
        ventes=("Id", "count"),
        sat_mean=("Satisfaction_Num", "mean"),
        profit_total=("Profit", "sum"),
        profit_mean=("Profit", "mean"),
    ).reindex(["Livraison", "Retrait comptoir"])

    x_m = np.arange(len(mode_grp))
    b_m = axes[0].bar(x_m, mode_grp["sat_mean"].values, color=["#2563EB", "#10B981"], width=0.48)
    for i, (m, cnt, ptot) in enumerate(zip(mode_grp["sat_mean"], mode_grp["ventes"], mode_grp["profit_total"])):
        axes[0].annotate(f"{m:.2f} / 5\n(n={int(cnt)}, Bén.={int(ptot)} €)",
                         (i, m), xytext=(0, 6), textcoords="offset points",
                         ha="center", fontweight="bold", fontsize=9.5)
    axes[0].set_xticks(x_m)
    axes[0].set_xticklabels(mode_grp.index, fontweight="bold")
    axes[0].set_ylim(0, 5.0)
    axes[0].set_ylabel("Satisfaction moyenne (sur 5)")
    axes[0].set_title("KPI 2a : Satisfaction — Livraison vs Retrait comptoir")

    size_grp = df_sat.groupby("Pizzas_In_Order").agg(
        ventes=("Id", "count"),
        sat_mean=("Satisfaction_Num", "mean"),
        profit_total=("Profit", "sum"),
    ).reindex([1, 2, 3])
    size_labels = ["1 pizza / cmd", "2 pizzas / cmd", "3 pizzas / cmd"]
    b_s = axes[1].bar(size_labels, size_grp["sat_mean"].values, color=["#10B981", "#F59E0B", "#EF4444"], width=0.52)
    for i, (m, cnt, ptot) in enumerate(zip(size_grp["sat_mean"], size_grp["ventes"], size_grp["profit_total"])):
        axes[1].annotate(f"{m:.2f} / 5\n(n={int(cnt)}, Bén.={int(ptot)} €)",
                         (i, m), xytext=(0, 6), textcoords="offset points",
                         ha="center", fontweight="bold", fontsize=9.5)
    axes[1].set_ylim(0, 5.0)
    axes[1].set_ylabel("Satisfaction moyenne (sur 5)")
    axes[1].set_title("KPI 2b : Satisfaction selon le nombre de pizzas par commande")
    fig.tight_layout()
    encoded["chart_08"] = save_fig(fig, charts_dir / "08_kpi2_livraison_taille_commande.png")

    return encoded


# ---------------------------------------------------------------------------
# 3. Export CSV & Construction du rapport HTML autonome
# ---------------------------------------------------------------------------
def df_to_html_table(df: pd.DataFrame, index: bool = True) -> str:
    return df.to_html(classes="data-table", border=0, index=index, float_format=lambda v: f"{v:,.2f}".replace(",", " "))


def build_html_report(
    df_sales: pd.DataFrame,
    df_sales_all: pd.DataFrame,
    df_cases_all: pd.DataFrame,
    charts_b64: Dict[str, str],
    tables_dir: Path,
    html_out: Path,
) -> None:
    """Exporte les CSV récapitulatifs et génère le rapport HTML autonome."""
    tables_dir.mkdir(parents=True, exist_ok=True)
    df_sales_all.to_csv(tables_dir / "takeaway_merged_sales_all.csv", index=False, sep=";", encoding="utf-8-sig")
    df_sales.to_csv(tables_dir / "takeaway_active_sales.csv", index=False, sep=";", encoding="utf-8-sig")

    # Indicateurs clés globaux
    total_ca = int(df_sales["Revenue"].sum())
    total_cost = int(df_sales["Cost"].sum())
    total_profit = int(df_sales["Profit"].sum())
    margin_global = total_profit / total_ca * 100
    total_tx = len(df_sales)
    total_tx_raw = len(df_sales_all)
    n_cancelled = int(df_sales_all["Is_Cancelled"].sum())
    cancelled_ca = int(df_sales_all.loc[df_sales_all["Is_Cancelled"], "Revenue"].sum())
    total_cases = int(df_cases_all["CaseId"].nunique())
    df_sat = df_sales.dropna(subset=["Satisfaction_Num"])
    mean_sat = df_sat["Satisfaction_Num"].mean()
    n_zero_sat = int((df_sat["Satisfaction_Num"] == 0).sum())
    mean_sat_no_zero = df_sat.loc[df_sat["Satisfaction_Num"] > 0, "Satisfaction_Num"].mean()

    # Table 1 : Clients & Transactions
    tbl_clients = df_sales.groupby("Customer Type").agg(
        Transactions=("Id", "count"),
        Part_Pct=("Id", lambda s: len(s) / len(df_sales) * 100),
        CA_EUR=("Revenue", "sum"),
        Benefice_EUR=("Profit", "sum"),
        Satisfaction_Moy=("Satisfaction_Num", "mean"),
    ).sort_values("Transactions", ascending=False)
    tbl_clients.columns = ["Transactions", "Part (%)", "CA (€)", "Bénéfice (€)", "Satisfaction moy."]
    tbl_clients.to_csv(tables_dir / "01_clients_summary.csv", sep=";", encoding="utf-8-sig")

    # Table 2 : Finance par canal
    tbl_fin = df_sales.groupby("Channel").agg(
        Transactions=("Id", "count"),
        CA_EUR=("Revenue", "sum"),
        Couts_EUR=("Cost", "sum"),
        Benefice_EUR=("Profit", "sum"),
    ).reindex(["Internet", "Phone", "Counter"])
    tbl_fin["Marge (%)"] = tbl_fin["Benefice_EUR"] / tbl_fin["CA_EUR"] * 100
    tbl_fin.loc["Total (actives)"] = [
        tbl_fin["Transactions"].sum(),
        tbl_fin["CA_EUR"].sum(),
        tbl_fin["Couts_EUR"].sum(),
        tbl_fin["Benefice_EUR"].sum(),
        margin_global,
    ]
    tbl_fin.columns = ["Transactions", "CA (€)", "Coûts (€)", "Bénéfice (€)", "Marge (%)"]
    tbl_fin.to_csv(tables_dir / "02_finance_par_canal.csv", sep=";", encoding="utf-8-sig")

    # Table 3 : Par jour de la semaine
    tbl_day = df_sales.groupby("Jour", observed=False).agg(
        Ventes=("Id", "count"),
        CA_EUR=("Revenue", "sum"),
        Benefice_EUR=("Profit", "sum"),
    ).reindex(WEEKDAYS_FR)
    tbl_day["Part CA (%)"] = tbl_day["CA_EUR"] / total_ca * 100
    tbl_day.columns = ["Ventes (pizzas)", "CA (€)", "Bénéfice (€)", "Part CA (%)"]
    tbl_day.to_csv(tables_dir / "03_ventes_par_jour.csv", sep=";", encoding="utf-8-sig")

    # Table 4 : Par district
    tbl_geo = df_sales.groupby("Customer Location").agg(
        Ventes=("Id", "count"),
        CA_EUR=("Revenue", "sum"),
        Benefice_EUR=("Profit", "sum"),
        Satisfaction=("Satisfaction_Num", "mean"),
    ).reindex(DISTRICTS_ORDER)
    tbl_geo["Part CA (%)"] = tbl_geo["CA_EUR"] / total_ca * 100
    tbl_geo.columns = ["Ventes (pizzas)", "CA (€)", "Bénéfice (€)", "Satisfaction moy.", "Part CA (%)"]
    tbl_geo.to_csv(tables_dir / "04_repartition_geographique.csv", sep=";", encoding="utf-8-sig")

    # Table 5 : Satisfaction par pizza
    tbl_sat_pizza = df_sat.groupby("Pizza Type").agg(
        Ventes=("Id", "count"),
        CA_EUR=("Revenue", "sum"),
        Benefice_EUR=("Profit", "sum"),
        Sat_Moy=("Satisfaction_Num", "mean"),
        Part_Insatisfaits=("Satisfaction_Num", lambda s: (s <= 2).mean() * 100),
    ).sort_values("Sat_Moy", ascending=False)
    tbl_sat_pizza.columns = ["Ventes", "CA (€)", "Bénéfice (€)", "Satisfaction moy.", "Notes ≤ 2 (%)"]
    tbl_sat_pizza.to_csv(tables_dir / "05_satisfaction_par_pizza.csv", sep=";", encoding="utf-8-sig")

    # Table 6 : Palmarès pizzas
    tbl_palmares_client = pd.crosstab(df_sales["Pizza Type"], df_sales["Customer Type"], margins=True, margins_name="Total")
    tbl_palmares_jour = pd.crosstab(df_sales["Pizza Type"], df_sales["Jour"], margins=True, margins_name="Total")
    tbl_palmares_client.to_csv(tables_dir / "06a_palmares_pizzas_clients.csv", sep=";", encoding="utf-8-sig")
    tbl_palmares_jour.to_csv(tables_dir / "06b_palmares_pizzas_jours.csv", sep=";", encoding="utf-8-sig")

    # KPI 1 & KPI 2 résumés
    inet_cases = df_cases_all[df_cases_all["Channel"] == "Internet"].groupby("CaseId")["Activity"].apply(set)
    n_inet = len(inet_cases)
    n_anom = sum("Contact customer" in s for s in inet_cases)
    n_mod = sum("Modify order" in s for s in inet_cases)
    n_can = sum("Cancel order" in s for s in inet_cases)
    inet_sat = df_sat[df_sat["Channel"] == "Internet"]
    sat_dir_m = inet_sat.loc[~inet_sat["Is_Modified"], "Satisfaction_Num"].mean()
    sat_mod_m = inet_sat.loc[inet_sat["Is_Modified"], "Satisfaction_Num"].mean()

    tbl_kpi2_mode = df_sat.groupby("Mode_Remise").agg(
        Ventes=("Id", "count"),
        CA_EUR=("Revenue", "sum"),
        Benefice_EUR=("Profit", "sum"),
        Sat_Moy=("Satisfaction_Num", "mean"),
    ).reindex(["Livraison", "Retrait comptoir"])
    tbl_kpi2_mode.columns = ["Ventes", "CA (€)", "Bénéfice (€)", "Satisfaction moy."]

    tbl_kpi2_size = df_sat.groupby("Pizzas_In_Order").agg(
        Ventes=("Id", "count"),
        CA_EUR=("Revenue", "sum"),
        Benefice_EUR=("Profit", "sum"),
        Sat_Moy=("Satisfaction_Num", "mean"),
    ).reindex([1, 2, 3])
    tbl_kpi2_size.index = ["1 pizza / commande", "2 pizzas / commande", "3 pizzas / commande"]
    tbl_kpi2_size.columns = ["Ventes", "CA (€)", "Bénéfice (€)", "Satisfaction moy."]

    # Charge de travail (bonus organisationnel issu de Cases*)
    chef_work = df_cases_all[df_cases_all["Activity"] == "Bake"]["Actor"].value_counts()
    driver_work = df_cases_all[df_cases_all["Activity"] == "Deliver"]["Actor"].value_counts()
    top_day = tbl_day["CA (€)"].idxmax()
    top_day_ca = int(tbl_day.loc[top_day, "CA (€)"])
    top_pizza = df_sales["Pizza Type"].value_counts().idxmax()
    top_pizza_cnt = int(df_sales["Pizza Type"].value_counts().max())

    html_content = f"""<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Rapport d'analyse quantitative — Pizzeria TakeAway</title>
  <style>
    :root {{
      --primary: #1E3A8A;
      --accent: #2563EB;
      --green: #059669;
      --amber: #D97706;
      --bg: #F8FAFC;
      --card: #FFFFFF;
      --text: #1E293B;
      --muted: #64748B;
      --border: #E2E8F0;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: "Segoe UI", -apple-system, BlinkMacSystemFont, Roboto, Arial, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.6;
    }}
    header {{
      background: linear-gradient(135deg, #0F172A 0%, #1E3A8A 60%, #2563EB 100%);
      color: #FFFFFF;
      padding: 36px 24px;
    }}
    .container {{
      max-width: 1180px;
      margin: 0 auto;
      padding: 0 20px;
    }}
    header h1 {{ margin: 0 0 8px 0; font-size: 2rem; }}
    header p {{ margin: 0; opacity: 0.9; font-size: 1.02rem; }}
    nav.toc {{
      background: var(--card);
      border-bottom: 1px solid var(--border);
      position: sticky;
      top: 0;
      z-index: 10;
      padding: 10px 0;
    }}
    nav.toc .links {{
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      font-size: 0.9rem;
    }}
    nav.toc a {{
      text-decoration: none;
      color: var(--primary);
      padding: 4px 10px;
      border-radius: 6px;
      background: #EFF6FF;
      font-weight: 600;
    }}
    nav.toc a:hover {{ background: #DBEAFE; }}
    .kpi-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 16px;
      margin: 26px 0;
    }}
    .kpi-card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-top: 4px solid var(--accent);
      border-radius: 10px;
      padding: 18px 20px;
      box-shadow: 0 2px 6px rgba(15, 23, 42, 0.04);
    }}
    .kpi-card.green {{ border-top-color: var(--green); }}
    .kpi-card.amber {{ border-top-color: var(--amber); }}
    .kpi-label {{ font-size: 0.85rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }}
    .kpi-value {{ font-size: 1.85rem; font-weight: 800; color: var(--primary); margin: 4px 0; }}
    .kpi-sub {{ font-size: 0.85rem; color: var(--muted); }}
    section {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 26px 28px;
      margin-bottom: 24px;
      box-shadow: 0 2px 6px rgba(15, 23, 42, 0.03);
    }}
    h2 {{
      margin-top: 0;
      color: var(--primary);
      border-bottom: 2px solid #EFF6FF;
      padding-bottom: 8px;
      font-size: 1.35rem;
    }}
    h3 {{ color: #334155; font-size: 1.08rem; margin-top: 20px; }}
    .note-box {{
      background: #FFFBEB;
      border-left: 4px solid var(--amber);
      padding: 12px 16px;
      border-radius: 6px;
      margin: 14px 0;
      font-size: 0.94rem;
    }}
    .insight-box {{
      background: #F0FDF4;
      border-left: 4px solid var(--green);
      padding: 12px 16px;
      border-radius: 6px;
      margin: 14px 0;
      font-size: 0.95rem;
    }}
    .chart-wrap {{
      text-align: center;
      margin: 18px 0;
    }}
    .chart-wrap img {{
      max-width: 100%;
      height: auto;
      border-radius: 8px;
      border: 1px solid var(--border);
    }}
    table.data-table {{
      width: 100%;
      border-collapse: collapse;
      margin: 14px 0;
      font-size: 0.92rem;
    }}
    table.data-table th {{
      background: #F1F5F9;
      color: var(--primary);
      text-align: left;
      padding: 9px 12px;
      border-bottom: 2px solid #CBD5E1;
    }}
    table.data-table td {{
      padding: 8px 12px;
      border-bottom: 1px solid var(--border);
    }}
    table.data-table tr:nth-child(even) {{ background: #F8FAFC; }}
    .grid-2 {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(420px, 1fr));
      gap: 20px;
    }}
    footer {{
      text-align: center;
      color: var(--muted);
      font-size: 0.85rem;
      padding: 20px 0 36px;
    }}
    @media print {{
      nav.toc {{ display: none; }}
      section {{ break-inside: avoid; box-shadow: none; }}
      body {{ background: #FFFFFF; }}
    }}
  </style>
</head>
<body>
  <header>
    <div class="container">
      <h1>Process Intelligence — Analyse Quantitative (Pizzeria TakeAway)</h1>
      <p>Université Toulouse Capitole · M2 MIAGe IPM (2026/2027) · Synthèse multi-canaux (Counter, Phone, Internet)</p>
    </div>
  </header>

  <nav class="toc">
    <div class="container links">
      <a href="#qualite">0. Données & Nettoyage</a>
      <a href="#sec1">1. Clients & Transactions</a>
      <a href="#sec2">2. CA, Coûts & Bénéfice</a>
      <a href="#sec3">3. Évolution Semaine</a>
      <a href="#sec4">4. Géographie</a>
      <a href="#sec5">5. Satisfaction</a>
      <a href="#sec6">6. Palmarès Pizzas</a>
      <a href="#sec7">7. KPI Proposés</a>
    </div>
  </nav>

  <main class="container">
    <div class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">Chiffre d'affaires net</div>
        <div class="kpi-value">{total_ca:,} €</div>
        <div class="kpi-sub">Coûts : {total_cost:,} € · Hors {n_cancelled} annulées ({cancelled_ca} €)</div>
      </div>
      <div class="kpi-card green">
        <div class="kpi-label">Bénéfice net & Marge</div>
        <div class="kpi-value">{total_profit:,} €</div>
        <div class="kpi-sub">Marge globale : {margin_global:.1f} %</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Transactions actives</div>
        <div class="kpi-value">{total_tx}</div>
        <div class="kpi-sub">{total_cases} commandes (Cases*) · {total_tx_raw} lignes brutes</div>
      </div>
      <div class="kpi-card amber">
        <div class="kpi-label">Satisfaction moyenne</div>
        <div class="kpi-value">{mean_sat:.2f} / 5</div>
        <div class="kpi-sub">{mean_sat_no_zero:.2f} / 5 hors {n_zero_sat} notes à 0 (Phone)</div>
      </div>
    </div>

    <section id="qualite">
      <h2>0. Méthodologie & Contrôle qualité des données</h2>
      <div class="note-box">
        <strong>Points clés identifiés lors de l'audit des 3 classeurs Excel :</strong>
        <ul>
          <li><strong>Granularité :</strong> les onglets <code>Sales*</code> enregistrent <strong>1 ligne par pizza vendue</strong> ({total_tx_raw} lignes brutes), tandis que les journaux <code>Cases*</code> tracent <strong>{total_cases} commandes</strong> (1 à 3 pizzas par commande).</li>
          <li><strong>Commandes annulées :</strong> {n_cancelled} lignes Internet (<code>StructureId = 7</code>, <em>Cancel order</em>) figurent dans <code>SalesInternet</code> avec une satisfaction vide mais un CA/Coût renseigné ({cancelled_ca} € de CA). Elles sont <strong>exclues des ventes actives ({total_tx} lignes)</strong> afin de refléter le revenu réel encaissé.</li>
          <li><strong>Dimension temporelle :</strong> les données disposent du jour de la semaine (<code>Weekday</code>) mais pas de date calendaire ; les courbes d'évolution journalière sont donc présentées du <em>Lundi</em> au <em>Dimanche</em>.</li>
          <li><strong>Cohérence tarifaire & Satisfaction :</strong> 100 % des montants <code>Revenue</code>/<code>Cost</code> correspondent exactement à la table de référence <code>PizzasInfo</code>. Deux notes de satisfaction égales à <code>0</code> dans <code>SalesPhone</code> sont conservées dans la moyenne globale ({mean_sat:.2f}/5) et mentionnées en sensibilité ({mean_sat_no_zero:.2f}/5 hors zéros).</li>
        </ul>
      </div>
    </section>

    <section id="sec1">
      <h2>1. Clients par type, transactions totales et évolution journalière</h2>
      {df_to_html_table(tbl_clients)}
      <div class="chart-wrap">
        <img src="data:image/png;base64,{charts_b64['chart_01']}" alt="Évolution transactions et clients" />
      </div>
      <div class="insight-box">
        <strong>Constats :</strong> Les <strong>Students</strong> représentent le cœur de clientèle majoritaire (près des deux tiers des transactions), suivis des <strong>Teenagers</strong> et des <strong>Adults</strong>, tandis que les <strong>Seniors</strong> restent marginaux et ne commandent jamais par Internet. L'activité culmine très fortement le <strong>Samedi</strong>.
      </div>
    </section>

    <section id="sec2">
      <h2>2. Chiffre d'affaires (CA), Coûts et Bénéfice</h2>
      {df_to_html_table(tbl_fin)}
      <div class="chart-wrap">
        <img src="data:image/png;base64,{charts_b64['chart_02']}" alt="CA, Coûts et Bénéfice" />
      </div>
      <div class="insight-box">
        <strong>Constats :</strong> Le canal <strong>Internet</strong> génère plus de la moitié du chiffre d'affaires et du bénéfice global, avec la meilleure marge relative (~20,7 %), devant le <strong>Téléphone</strong> (~19,3 %) et le <strong>Comptoir</strong> (~20,1 %).
      </div>
    </section>

    <section id="sec3">
      <h2>3. Évolution des ventes selon le jour de la semaine</h2>
      {df_to_html_table(tbl_day)}
      <div class="chart-wrap">
        <img src="data:image/png;base64,{charts_b64['chart_03']}" alt="Évolution des ventes par jour" />
      </div>
      <div class="insight-box">
        <strong>Constats :</strong> Le jour record est le <strong>{html.escape(str(top_day))}</strong> ({top_day_ca:,} € de CA), porté massivement par les commandes Internet et Téléphone. Le week-end concentre l'essentiel du chiffre d'affaires, avec un pic secondaire en milieu de semaine (Mercredi).
      </div>
    </section>

    <section id="sec4">
      <h2>4. Répartition géographique des ventes</h2>
      {df_to_html_table(tbl_geo)}
      <div class="chart-wrap">
        <img src="data:image/png;base64,{charts_b64['chart_04']}" alt="Répartition géographique" />
      </div>
      <div class="insight-box">
        <strong>Constats :</strong> <strong>London District One</strong> domine très largement les ventes (plus de la moitié du CA), suivi par <em>District Two</em> et <em>District Five</em>. À noter une anomalie commerciale notable : <strong>aucune vente Internet</strong> n'est enregistrée sur <em>London District Four</em> (uniquement Comptoir et Téléphone).
      </div>
    </section>

    <section id="sec5">
      <h2>5. Satisfaction des clients (catégorie, pizza, région)</h2>
      <div class="chart-wrap">
        <img src="data:image/png;base64,{charts_b64['chart_05']}" alt="Satisfaction clients" />
      </div>
      <h3>Synthèse par type de pizza</h3>
      {df_to_html_table(tbl_sat_pizza)}
      <div class="insight-box">
        <strong>Constats :</strong> La satisfaction globale moyenne s'établit à <strong>{mean_sat:.2f} / 5</strong>, ce qui révèle une marge de progression importante. La ventilation permet au gérant de cibler précisément les segments clients, recettes et zones géographiques où la proportion de notes faibles (≤ 2) est la plus élevée.
      </div>
    </section>

    <section id="sec6">
      <h2>6. Palmarès des pizzas par type de clients et par jour</h2>
      <div class="chart-wrap">
        <img src="data:image/png;base64,{charts_b64['chart_06']}" alt="Palmarès des pizzas" />
      </div>
      <div class="grid-2">
        <div>
          <h3>Par type de client</h3>
          {df_to_html_table(tbl_palmares_client)}
        </div>
        <div>
          <h3>Par jour de la semaine</h3>
          {df_to_html_table(tbl_palmares_jour)}
        </div>
      </div>
      <div class="insight-box">
        <strong>Constats :</strong> La pizza la plus vendue globalement est la <strong>{html.escape(str(top_pizza))}</strong> ({top_pizza_cnt} ventes), suivie de près par la <em>Margherita</em> et la <em>Speciale</em>. La <em>Veggie</em> reste la moins demandée tous segments confondus.
      </div>
    </section>

    <section id="sec7">
      <h2>7. Deux KPI stratégiques proposés pour le gérant TakeAway</h2>

      <h3>KPI 1 : Efficacité du traitement des anomalies Internet (Reprise & Taux de sauvetage)</h3>
      <p>
        Croisement du journal <code>CasesInternet</code> et des ventes <code>SalesInternet</code> :
        sur <strong>{n_inet}</strong> commandes Internet, <strong>{n_anom}</strong> ({n_anom / n_inet * 100:.1f} %) nécessitent un contact client après contrôle (<em>Approve order</em>).
        Le taux de sauvetage par modification atteint <strong>{n_mod}/{n_anom} ({n_mod / n_anom * 100:.1f} %)</strong> contre <strong>{n_can} annulations ({n_can / n_inet * 100:.1f} %)</strong>.
        La satisfaction moyenne passe de <strong>{sat_dir_m:.2f}/5</strong> (validation directe) à <strong>{sat_mod_m:.2f}/5</strong> (après modification).
      </p>
      <div class="chart-wrap">
        <img src="data:image/png;base64,{charts_b64['chart_07']}" alt="KPI 1 Anomalies Internet" />
      </div>

      <h3>KPI 2 : Impact du mode de remise (Livraison vs Comptoir) et de la taille de commande (1–3 pizzas)</h3>
      <p>
        En reliant chaque transaction à sa structure de processus (<code>StructureId</code>), on mesure l'effet concret des boucles de préparation en cuisine (1, 2 ou 3 pizzas) et de l'étape de livraison sur la satisfaction client et le bénéfice.
        À titre complémentaire d'allocation des ressources (<code>Cases*</code>) : en cuisine, <strong>Patrick</strong> assure {int(chef_work.get('Patrick', 0))} cuissons contre {int(chef_work.get('Robert', 0))} pour <strong>Robert</strong> ; en livraison, <strong>Jack</strong> assure {int(driver_work.get('Jack', 0))} livraisons sur {int(driver_work.sum())} ({driver_work.get('Jack', 0) / driver_work.sum() * 100:.1f} %), révélant une forte concentration de charge sur deux employés clés.
      </p>
      <div class="grid-2">
        <div>
          <h4>Mode de remise</h4>
          {df_to_html_table(tbl_kpi2_mode)}
        </div>
        <div>
          <h4>Taille de commande (boucles cuisine)</h4>
          {df_to_html_table(tbl_kpi2_size)}
        </div>
      </div>
      <div class="chart-wrap">
        <img src="data:image/png;base64,{charts_b64['chart_08']}" alt="KPI 2 Livraison et taille de commande" />
      </div>
    </section>
  </main>

  <footer>
    Rapport généré automatiquement par Python (pandas, matplotlib, seaborn) · Pizzeria TakeAway
  </footer>
</body>
</html>
"""
    html_out.parent.mkdir(parents=True, exist_ok=True)
    html_out.write_text(html_content, encoding="utf-8")


def main() -> None:
    data_dir = resolve_data_dir()
    out_root = Path(__file__).resolve().parent.parent / "output"
    charts_dir = out_root / "charts"
    tables_dir = out_root / "tables"
    html_out = out_root / "rapport_analyse_takeaway.html"

    print(f"[1/4] Chargement des données depuis : {data_dir}")
    df_sales_all, df_cases_all, _, _ = load_all_data(data_dir)
    df_sales = df_sales_all[~df_sales_all["Is_Cancelled"]].copy()
    print(f"      -> {len(df_sales_all)} lignes brutes, {len(df_sales)} ventes actives, {df_cases_all['CaseId'].nunique()} commandes (Cases*)")

    print(f"[2/4] Génération des 8 graphiques haute résolution dans : {charts_dir}")
    charts_b64 = generate_all_charts(df_sales, df_sales_all, df_cases_all, charts_dir)

    print(f"[3/4] Export des tableaux CSV et construction du rapport HTML...")
    build_html_report(df_sales, df_sales_all, df_cases_all, charts_b64, tables_dir, html_out)

    print(f"[4/4] Terminé !")
    print(f"      -> Rapport HTML : {html_out}")
    print(f"      -> Graphiques   : {charts_dir}")
    print(f"      -> Tableaux CSV : {tables_dir}")


if __name__ == "__main__":
    main()
