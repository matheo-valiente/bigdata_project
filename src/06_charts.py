"""Step 6 - figures for the report, drawn from the gold CSV files.

Reads two gold tables:
  home_advantage_by_season.csv   one row per league x season (+ league "ALL")
  home_advantage_by_period.csv   one row per league x period (+ league "ALL")
and writes two PNG files:
  report/fig_a_home_win_rate_by_season.png   trend over the 7 seasons, 2020-21 highlighted
  report/fig_b_home_win_rate_by_period.png   before / closed doors / after, by league

  python src/06_charts.py                              # on Onyxia: gold CSV read from S3
  python src/06_charts.py --gold out/gold              # local folder (e.g. after a local test)
  python src/06_charts.py --gold out/gold --out report

Only needs matplotlib (pip install matplotlib if missing). For S3, the CSV files are
copied to a temp folder with the aws CLI, the same way as src/04_verify.sh.
"""
import argparse
import csv
import os
import shutil
import subprocess
import tempfile
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")  # no screen in a pod or a terminal: draw straight to a file
import matplotlib.pyplot as plt  # noqa: E402  (must come after matplotlib.use)
from matplotlib.ticker import PercentFormatter  # noqa: E402

PREFIX = "bigdata_project"
FILES = ["home_advantage_by_season.csv", "home_advantage_by_period.csv"]

# Fixed colour per league (never depends on the order of the rows), and readable names.
LEAGUES = {
    "en.1": ("Premier League", "#257de0"),
    "es.1": ("LaLiga", "#f47230"),
    "de.1": ("Bundesliga", "#00b894"),
    "it.1": ("Serie A", "#f2a600"),
    "fr.1": ("Ligue 1", "#ee7fac"),
}
ALL_LABEL, ALL_COLOR = "5 leagues", "#191919"
PERIODS = {  # period code in gold -> (label, colour)
    "1_pre_covid": ("Before (to 7 Mar 2020)", "#9c9c9c"),
    "2_closed_doors": ("Closed doors (8 Mar 2020 - Jun 2021)", "#e76624"),
    "3_post_covid": ("After (2021-22 to 2023-24)", "#257de0"),
}
TEXT, GRID = "#191919", "#e5e5e5"


def parse_args():
    bucket = os.environ.get("BUCKET") or os.environ.get("KUBERNETES_NAMESPACE", "")
    p = argparse.ArgumentParser()
    p.add_argument("--gold", default=f"s3://{bucket}/{PREFIX}/gold",
                   help="folder with the gold CSV files, local or s3://")
    p.add_argument("--out", default="report", help="folder where the PNG files are written")
    return p.parse_args()


def fetch_gold(gold):
    """Return (local folder holding the CSV files, temp folder to delete or None)."""
    if not gold.startswith("s3://"):
        return gold, None
    tmp = tempfile.mkdtemp()
    for name in FILES:
        subprocess.run(["aws", "s3", "cp", "--only-show-errors", f"{gold.rstrip('/')}/{name}",
                        os.path.join(tmp, name)], check=True)
    return tmp, tmp


def read_csv(folder, name):
    with open(os.path.join(folder, name), encoding="utf-8") as f:
        return list(csv.DictReader(f))


def style(ax):
    """Light grid behind the data, no top/right frame: the data stays in front."""
    ax.set_axisbelow(True)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.tick_params(colors=TEXT, labelsize=9)
    ax.yaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))


def figure_by_season(rows, path):
    # series[league] = [(season, home_win_rate), ...] sorted by season
    series = defaultdict(list)
    for r in rows:
        series[r["league"]].append((r["season"], float(r["home_win_rate"])))
    seasons = sorted({s for pts in series.values() for s, _ in pts})
    x = {s: i for i, s in enumerate(seasons)}

    fig, ax = plt.subplots(figsize=(8, 4.2), dpi=200)
    # Highlight the Covid seasons. 2020-21 was played (almost) entirely without fans;
    # in 2019-20 only the end of the season was (from March 2020): lighter, hatched band.
    if "2019-20" in x:
        ax.axvspan(x["2019-20"] - 0.5, x["2019-20"] + 0.5, facecolor="none",
                   edgecolor="#f4c7ae", hatch="///", linewidth=0)
    if "2020-21" in x:
        ax.axvspan(x["2020-21"] - 0.5, x["2020-21"] + 0.5, color="#fbe3d6")
        ax.text(x["2020-21"], 0.995, "2020-21\nclosed doors", transform=ax.get_xaxis_transform(),
                ha="center", va="top", fontsize=8, color="#b5490f", fontweight="bold")

    for code, (label, color) in LEAGUES.items():
        pts = sorted(series.get(code, []))
        ax.plot([x[s] for s, _ in pts], [v for _, v in pts], color=color, linewidth=1.6,
                marker="o", markersize=4, label=label)
    pts = sorted(series.get("ALL", []))
    ax.plot([x[s] for s, _ in pts], [v for _, v in pts], color=ALL_COLOR, linewidth=2.8,
            marker="o", markersize=5, label=ALL_LABEL, zorder=5)
    # one label only: the 5-league value of the closed-doors season (no number on every point)
    for s, v in pts:
        if s == "2020-21":
            ax.annotate(f"{v:.1%}", (x[s], v), textcoords="offset points", xytext=(0, -8),
                        ha="center", va="top", fontsize=8, color=TEXT, fontweight="bold",
                        bbox=dict(boxstyle="round,pad=0.15", facecolor="white", edgecolor="none"))

    ax.set_xticks(range(len(seasons)), seasons)
    ax.set_xlim(-0.5, len(seasons) - 0.5)
    style(ax)
    ax.set_ylabel("Home win rate", color=TEXT, fontsize=9)
    ax.set_title("Home win rate by season and league", loc="left", fontsize=11, color=TEXT)
    ax.legend(ncol=6, fontsize=8, frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.09),
              handlelength=1.5, columnspacing=1.2)
    fig.text(0.01, 0.01, "Source: openfootball/football.json (CC0), gold table home_advantage_by_season",
             fontsize=7, color="#666666")
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(path)
    plt.close(fig)


def figure_by_period(rows, path):
    # data[league][period] = (rate, ci_low, ci_high)
    data = defaultdict(dict)
    for r in rows:
        data[r["league"]][r["period"]] = (float(r["home_win_rate"]), float(r["home_win_rate_ci95_low"]),
                                          float(r["home_win_rate_ci95_high"]))
    groups = [(c, name) for c, (name, _) in LEAGUES.items()] + [("ALL", ALL_LABEL)]

    fig, ax = plt.subplots(figsize=(8, 4.2), dpi=200)
    width = 0.26
    for j, (period, (label, color)) in enumerate(PERIODS.items()):
        xs, ys, err_low, err_high = [], [], [], []
        for i, (code, _) in enumerate(groups):
            if period not in data[code]:
                continue
            rate, low, high = data[code][period]
            xs.append(i + (j - 1) * width)
            ys.append(rate)
            err_low.append(rate - low)
            err_high.append(high - rate)
        # bar a little thinner than its slot: a gap of surface between neighbours
        ax.bar(xs, ys, width=width * 0.9, color=color, label=label)
        ax.errorbar(xs, ys, yerr=[err_low, err_high], fmt="none", ecolor="#444444",
                    elinewidth=0.8, capsize=2)
        if period == "2_closed_doors":  # the value that answers the question
            for xv, yv in zip(xs, ys):
                ax.text(xv, 0.012, f"{yv:.0%}", ha="center", va="bottom", fontsize=7,
                        color="white", fontweight="bold")

    ax.axvline(len(groups) - 1.5, color="#bbbbbb", linewidth=0.8, linestyle=":")
    ax.set_xticks(range(len(groups)), [name for _, name in groups])
    ax.get_xticklabels()[-1].set_fontweight("bold")
    ax.set_ylim(0, 0.56)
    style(ax)
    ax.set_ylabel("Home win rate (95% CI)", color=TEXT, fontsize=9)
    ax.set_title("Home win rate before, during and after closed doors", loc="left", fontsize=11, color=TEXT)
    ax.legend(ncol=3, fontsize=8, frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.09))
    fig.text(0.01, 0.01, "Source: openfootball/football.json (CC0), gold table home_advantage_by_period",
             fontsize=7, color="#666666")
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(path)
    plt.close(fig)


def main():
    args = parse_args()
    folder, tmp = fetch_gold(args.gold)
    try:
        by_season = read_csv(folder, "home_advantage_by_season.csv")
        by_period = read_csv(folder, "home_advantage_by_period.csv")
    finally:
        if tmp:
            shutil.rmtree(tmp)

    os.makedirs(args.out, exist_ok=True)
    out_a = os.path.join(args.out, "fig_a_home_win_rate_by_season.png")
    out_b = os.path.join(args.out, "fig_b_home_win_rate_by_period.png")
    figure_by_season(by_season, out_a)
    figure_by_period(by_period, out_b)
    print(f"[charts] gold {args.gold}")
    print(f"[charts] wrote {out_a} ({len(by_season)} rows)")
    print(f"[charts] wrote {out_b} ({len(by_period)} rows)")


if __name__ == "__main__":
    main()
