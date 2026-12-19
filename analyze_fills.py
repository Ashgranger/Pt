"""Offline Good-Fill & Hyperliquid Lead-Lag Forensic Analyzer.

Plots the Green Line (Total Holding PnL proxy via mo_30s) vs. Blue Line
(Repeatable Fill Quality via cumulative mo_5s_bps), prints 500ms/1s/5s/15s/30s
markout diagnostics, and optionally summarizes lead_lag_moves.csv.
"""
from __future__ import annotations

import argparse
import math
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


def analyze_lead_lag(lead_csv: str) -> None:
    if not lead_csv or not os.path.exists(lead_csv):
        return
    ldf = pd.read_csv(lead_csv)
    if ldf.empty:
        return
    n = len(ldf)
    follow_pct = 100.0 * ldf["followed"].mean()
    valid_lags = ldf.loc[ldf["lag_ms"] >= 0, "lag_ms"]
    med_lag = valid_lags.median() if not valid_lags.empty else float("nan")
    print(f"\n=== HYPERLIQUID -> ARCUS LEAD-LAG REPORT ({lead_csv}, n={n} impulses) ===")
    print(f"Follow Rate (2s) : {follow_pct:.1f}% ({int(ldf['followed'].sum())}/{n})")
    print(f"Avg Pass-Through : {ldf['pass_through'].mean():.2f}x of HL move")
    print(f"Median 50% Lag   : {med_lag:.0f} ms" if not math.isnan(med_lag) else "Median 50% Lag   : N/A")
    print(
        f"Avg Arcus Move   : +250ms={ldf['arcus_250ms_bps'].abs().mean():.2f}b | "
        f"+500ms={ldf['arcus_500ms_bps'].abs().mean():.2f}b | "
        f"+1s={ldf['arcus_1s_bps'].abs().mean():.2f}b | +2s={ldf['arcus_2s_bps'].abs().mean():.2f}b"
    )


def analyze(csv_path: str, out_png: str, lead_csv: str = "lead_lag_moves.csv") -> None:
    df = pd.read_csv(csv_path)
    if df.empty:
        print("CSV is empty; collect fills first.")
        return

    n = len(df)
    good_rate = 100.0 * (df["verdict"] == "GOOD").mean()
    avg_edge = df["edge_bps"].mean()
    avg_mo5 = df["mo_5s_bps"].mean()
    se_mo5 = df["mo_5s_bps"].std(ddof=1) / math.sqrt(n) if n >= 2 else 0.0
    t_stat = (avg_mo5 / se_mo5) if se_mo5 > 1e-9 else 0.0

    print(f"\n=== GOOD-FILL FORENSIC SUMMARY ({csv_path}, n={n} fills) ===")
    print(f"Good Fill Rate : {good_rate:.1f}% ({(df['verdict']=='GOOD').sum()}/{n})")
    print(f"Avg Edge (0s)  : {avg_edge:+.2f} bps")
    if "mo_500ms_bps" in df.columns:
        print(f"Avg Markout .5s: {df['mo_500ms_bps'].mean():+.2f} bps")
    print(f"Avg Markout 5s : {avg_mo5:+.2f} bps  (SE={se_mo5:.2f} bps, t-stat={t_stat:+.2f})")
    print(f"Avg Markout 15s: {df['mo_15s_bps'].mean():+.2f} bps")
    print(f"Avg Markout 30s: {df['mo_30s_bps'].mean():+.2f} bps")

    print("\n--- Breakdown by Root Cause (why) ---")
    by_why = df.groupby("why").agg(
        fills=("fill_seq", "count"),
        avg_edge=("edge_bps", "mean"),
        avg_mo5=("mo_5s_bps", "mean"),
        avg_mo15=("mo_15s_bps", "mean"),
    ).sort_values("avg_mo5", ascending=False)
    print(by_why.to_string())

    print("\n--- Breakdown by Market Spread Bucket ---")
    df["spr_bucket"] = pd.cut(df["spr_bps"], bins=[0, 2, 4, 8, 100], labels=["0-2b", "2-4b", "4-8b", "8b+"])
    by_spr = df.groupby("spr_bucket", observed=False).agg(
        fills=("fill_seq", "count"),
        good_pct=("verdict", lambda s: 100.0 * (s == "GOOD").mean() if len(s) else 0.0),
        avg_mo5=("mo_5s_bps", "mean"),
    )
    print(by_spr.to_string())

    analyze_lead_lag(lead_csv)

    df["cum_blue_mo5"] = df["mo_5s_bps"].cumsum()
    df["cum_green_mo30"] = df["mo_30s_bps"].cumsum()
    df["cum_edge"] = df["edge_bps"].cumsum()

    fig, axes = plt.subplots(2, 1, figsize=(10, 7), gridspec_kw={"height_ratios": [2, 1]})
    ax = axes[0]
    ax.plot(df["fill_seq"], df["cum_green_mo30"], color="#16a34a", linewidth=2.0, label="Green Line: Cumulative 30s PnL (bps, noisy)")
    ax.plot(df["fill_seq"], df["cum_blue_mo5"], color="#2563eb", linewidth=2.4, label="Blue Line: Cumulative 5s Markout (bps, fill quality)")
    ax.plot(df["fill_seq"], df["cum_edge"], color="#94a3b8", linestyle="--", linewidth=1.3, label="Raw 0s Spread Edge Captured (bps)")
    ax.axhline(0.0, color="#334155", linewidth=0.8, alpha=0.6)
    ax.set_title(f"Fill Quality Audit (n={n} | Good={good_rate:.0f}% | Avg mo5s={avg_mo5:+.2f}b | t={t_stat:+.2f})", fontsize=12, fontweight="bold")
    ax.set_ylabel("Cumulative bps")
    ax.grid(True, alpha=0.25)
    ax.legend(loc="best", frameon=True)

    ax2 = axes[1]
    colors = ["#16a34a" if v == "GOOD" else ("#f59e0b" if v == "MIXED" else "#dc2626") for v in df["verdict"]]
    ax2.bar(df["fill_seq"], df["mo_5s_bps"], color=colors, width=0.75)
    ax2.axhline(0.0, color="#334155", linewidth=0.8)
    ax2.set_xlabel("Fill Sequence #")
    ax2.set_ylabel("Per-Fill 5s Markout (bps)")
    ax2.grid(True, alpha=0.25)

    plt.tight_layout()
    plt.savefig(out_png, dpi=150)
    plt.close(fig)
    print(f"\nSaved chart -> {out_png}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Analyze fill_markouts.csv and lead_lag_moves.csv")
    ap.add_argument("csv", nargs="?", default="fill_markouts.csv", help="Path to fill_markouts.csv")
    ap.add_argument("--lead-csv", default="lead_lag_moves.csv", help="Path to lead_lag_moves.csv")
    ap.add_argument("--out", default="fill_quality_report.png", help="Output PNG path")
    args = ap.parse_args()
    try:
        analyze(args.csv, args.out, args.lead_csv)
    except FileNotFoundError:
        print(f"File not found: {args.csv}", file=sys.stderr)
        sys.exit(1)
