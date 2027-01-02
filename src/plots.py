"""Figures for the report: punctuality by canton (Q3) and by hour of the day (Q4).

Input:   data/results/q3_cantons/, data/results/q4_hours/
Output:  docs/fig_q3_cantons.png, docs/fig_q4_hours.png
Usage:   python src/plots.py
"""
import matplotlib
matplotlib.use("Agg")                          # write files, no window
import matplotlib.pyplot as plt
import pandas as pd

BLUE, ORANGE, MUTED, GRID = "#257de0", "#f47230", "#666666", "#e4e4e4"
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.axisbelow": True, "grid.color": GRID})


def save(fig, path):
    fig.savefig(path, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"Saved {path}")


def q3_cantons():
    """One dot per canton, with the average over all Swiss stations (weighted by arrivals)."""
    df = pd.read_parquet("data/results/q3_cantons")
    df = df[df["country"] == "CH"].sort_values("punctual_pct")
    mean = (df["punctual_pct"] * df["arrivals"]).sum() / df["arrivals"].sum()
    y = range(len(df))

    fig, ax = plt.subplots(figsize=(7, 6.2))
    ax.axvline(mean, color=MUTED, linewidth=1.2, linestyle="--", zorder=1)
    ax.annotate(f"media {mean:.1f}".replace(".", ","), (mean, len(df) - 0.3), xytext=(-4, 0),
                textcoords="offset points", ha="right", va="center", fontsize=9, color=MUTED)
    ax.scatter(df["punctual_pct"], y, s=46, color=BLUE, zorder=3)
    for i, value in zip(y, df["punctual_pct"]):
        ax.annotate(f"{value:.1f}".replace(".", ","), (value, i), xytext=(8, 0), textcoords="offset points",
                    va="center", fontsize=8.5, bbox={"facecolor": "white", "edgecolor": "none", "pad": 1})
    ax.set_yticks(list(y), [f"{name} ({code})" for name, code in zip(df["canton_name"], df["canton"])])
    ax.tick_params(axis="y", length=0)
    ax.set_ylim(-0.7, len(df) + 0.2)
    ax.set_xlim(df["punctual_pct"].min() - 0.5, df["punctual_pct"].max() + 0.9)
    ax.set_xlabel("Arrivi puntuali dei treni (%)")
    ax.grid(axis="y")
    save(fig, "docs/fig_q3_cantons.png")


def q4_hours():
    """Weekdays vs weekend; the peak hours (7-9 and 17-19) are shaded."""
    df = pd.read_parquet("data/results/q4_hours")

    fig, ax = plt.subplots(figsize=(7, 4))
    for start in (7, 17):
        ax.axvspan(start - 0.5, start + 1.5, color="#f1f1f1", zorder=0)
        ax.text(start + 0.5, 80.4, "punta", ha="center", fontsize=8.5, color=MUTED)
    for day, label, color in (("weekday", "Feriali", BLUE), ("weekend", "Fine settimana", ORANGE)):
        d = df[df["day_type"] == day].sort_values("arr_hour")
        ax.plot(d["arr_hour"], d["punctual_pct"], color=color, linewidth=2, marker="o", markersize=4.5, label=label)
    ax.set_xlim(-0.5, 23.5)
    ax.set_ylim(80, 100)
    ax.set_xticks(range(0, 24, 2))
    ax.set_yticks(range(80, 101, 5))
    ax.set_xlabel("Ora di arrivo programmata")
    ax.set_ylabel("Arrivi puntuali (%)")
    ax.grid(axis="y")
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2)
    save(fig, "docs/fig_q4_hours.png")


q3_cantons()
q4_hours()
