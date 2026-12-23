"""Build the UC3 report figures from the exported feed run and scorer JSON.

Inputs (local export of the UC3 feed runs, see report section on how to export):
  /tmp/uc3_export_feed/bounded/region_profiles_pq  (or predictions parquet)
  /tmp/uc3_export_feed/bounded/predictions_avro
  /tmp/uc3_score_history.json

Outputs:
  reports/figures/uc3_ridgecrest_cell.png
  reports/figures/uc3_calibration_2019.png
  reports/data/uc3_ridgecrest_cell.csv
  reports/data/uc3_calibration_2019.csv
"""
from __future__ import annotations

import glob
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd
import pyarrow.parquet as pq

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXPORT = os.environ.get("UC3_EXPORT", "/tmp/uc3_export_feed")
SCORE_HISTORY = os.environ.get("UC3_SCORE_HISTORY", "/tmp/uc3_score_history.json")
RUN_ID = "uc3-bounded-feed-2019-a"
CELL = "35.5_-118.0"
M64 = pd.Timestamp("2019-07-04T17:33:49Z")
M71 = pd.Timestamp("2019-07-06T03:19:53Z")


def load_cell_predictions() -> pd.DataFrame:
    rows = []
    for f in glob.glob(f"{EXPORT}/bounded/predictions_avro/**/*.parquet", recursive=True):
        if "model_name=forecast_m3_7d" not in f.replace("\\", "/"):
            continue
        t = pq.read_table(
            f, columns=["run_id", "entity_id", "event_ms", "prediction", "baseline", "is_warmup"]
        ).to_pandas()
        sel = t[(t.run_id == RUN_ID) & (t.entity_id == CELL)]
        if len(sel):
            rows.append(sel)
    pred = pd.concat(rows, ignore_index=True).drop_duplicates("event_ms").sort_values("event_ms")
    pred["slot_utc"] = pd.to_datetime(pred.event_ms, unit="ms", utc=True)
    return pred.reset_index(drop=True)


def load_cell_profiles() -> pd.DataFrame:
    rows = []
    for f in glob.glob(f"{EXPORT}/bounded/region_profiles_pq/**/dt=2019-07-*/*.parquet", recursive=True):
        t = pq.read_table(f).to_pandas()
        sel = t[(t.run_id == RUN_ID) & (t.region_cell == CELL)]
        if len(sel):
            rows.append(sel)
    prof = pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()
    if len(prof):
        prof["slot_utc"] = pd.to_datetime(prof.slot_start, utc=True)
        prof = prof.drop_duplicates("slot_utc").sort_values("slot_utc")
    return prof.reset_index(drop=True)


def ridgecrest_figure() -> None:
    os.makedirs(os.path.join(REPO, "reports", "figures"), exist_ok=True)
    os.makedirs(os.path.join(REPO, "reports", "data"), exist_ok=True)
    pred = load_cell_predictions()
    prof = load_cell_profiles()
    lo = pd.Timestamp("2019-07-04T00:00:00Z")
    hi = pd.Timestamp("2019-07-17T18:00:00Z")
    pred = pred[(pred.slot_utc >= lo) & (pred.slot_utc <= hi)]
    prof = prof[(prof.slot_utc >= lo) & (prof.slot_utc <= hi)]

    merged = pred.merge(
        prof[
            [
                "slot_utc",
                "n_1d",
                "n_7d",
                "n_m3_30d",
                "max_mag_7d",
                "hours_since_m3",
                "rate_ratio_7d",
            ]
        ],
        on="slot_utc",
        how="left",
    )
    merged[["slot_utc", "event_ms", "prediction", "baseline", "is_warmup", "n_1d", "n_7d", "n_m3_30d", "max_mag_7d", "hours_since_m3", "rate_ratio_7d"]].to_csv(
        os.path.join(REPO, "reports", "data", "uc3_ridgecrest_cell.csv"), index=False
    )

    fig, (ax, axf) = plt.subplots(
        2, 1, figsize=(11, 6.2), sharex=True, gridspec_kw={"height_ratios": [2.2, 1.2]}
    )
    ax.plot(merged.slot_utc, merged.prediction, color="#1f4e9c", lw=2.2, label="forecast_m3_7d v1 forecast")
    ax.plot(merged.slot_utc, merged.baseline, color="#777777", lw=1.5, ls="--", label="climatology baseline")
    ax.axvline(M64, color="#d9822b", lw=1.6, ls=":")
    ax.axvline(M71, color="#c0392b", lw=1.6, ls=":")
    ax.text(M64, 1.03, " M6.4\n 4 Jul 17:33Z", color="#d9822b", fontsize=9, va="bottom")
    ax.text(M71, 1.03, " M7.1\n 6 Jul 03:19Z", color="#c0392b", fontsize=9, va="bottom")
    ax.set_ylim(-0.03, 1.22)
    ax.set_ylabel("P(M >= 3 in next 7 days)")
    ax.set_title(
        "UC3 forecast for the Ridgecrest cell 35.5N, 118.0W - 4 to 17 July 2019 (6 h slots, run uc3-bounded-feed-2019-a)"
    )
    ax.grid(alpha=0.25)
    ax.legend(loc="lower left", fontsize=9)

    axf.plot(merged.slot_utc, merged.n_1d, color="#2e7d32", lw=1.8, label="n_1d (M>=1.5, 24 h)")
    axf.plot(merged.slot_utc, merged.n_m3_30d, color="#8e44ad", lw=1.8, label="n_m3_30d (M>=3, 30 d)")
    axf.set_yscale("symlog", linthresh=10)
    axf.set_ylabel("event counts (symlog)")
    axf.grid(alpha=0.25)
    axf.legend(loc="upper right", fontsize=9)
    axf.xaxis.set_major_locator(mdates.DayLocator(interval=1))
    axf.xaxis.set_major_formatter(mdates.DateFormatter("%d %b"))
    fig.autofmt_xdate(rotation=0)
    fig.tight_layout()
    fig.savefig(os.path.join(REPO, "reports", "figures", "uc3_ridgecrest_cell.png"), dpi=160)
    plt.close(fig)
    print("wrote uc3_ridgecrest_cell.png / .csv; rows:", len(merged))


def calibration_figure() -> None:
    d = json.load(open(SCORE_HISTORY))
    cal = d["uc3"]["v1/2019"]["calibration"]
    df = pd.DataFrame(
        [
            {
                "bin": c["bin"],
                "n": c["n"],
                "mean_forecast": c["mean_forecast"],
                "observed": c["observed"],
            }
            for c in cal
        ]
    )
    df.to_csv(os.path.join(REPO, "reports", "data", "uc3_calibration_2019.csv"), index=False)
    # Bins with n>0 for the reliability curve; tiny-n bins are shown as counts.
    rel = df[df.n > 0].copy()
    fig, (ax, axn) = plt.subplots(1, 2, figsize=(11, 4.4))
    ax.plot([0, 1], [0, 1], color="#999999", ls="--", lw=1.2, label="perfect calibration")
    ax.plot(rel.mean_forecast, rel.observed, "o-", color="#1f4e9c", lw=1.8, ms=6, label="v1 (2019 hold-out)")
    for _, r in rel.iterrows():
        ax.annotate(
            f"n={int(r.n):,}",
            (r.mean_forecast, r.observed),
            textcoords="offset points",
            xytext=(5, -10),
            fontsize=7.5,
            color="#333333",
        )
    skill = d["uc3"]["v1/2019"]["brier_skill"]
    ax.set_xlim(0, 1.02)
    ax.set_ylim(0, 1.0)
    ax.set_xlabel("mean forecast probability in bin")
    ax.set_ylabel("observed M>=3 7-day frequency")
    ax.set_title(f"Calibration of forecast_m3_7d v1, 2019 hold-out (Brier skill {skill:.3f})")
    ax.grid(alpha=0.25)
    ax.legend(loc="upper left", fontsize=9)

    axn.bar(range(len(df)), df.n.clip(lower=1), color="#6c8ebf")
    axn.set_yscale("log")
    axn.set_xticks(range(len(df)))
    axn.set_xticklabels(df.bin, rotation=45, fontsize=8)
    axn.set_ylabel("rows per probability bin (log, 0 shown as 1)")
    axn.set_title("Rows per bin (204,400 cell-slots)")
    axn.grid(axis="y", alpha=0.25)
    fig.tight_layout()
    fig.savefig(os.path.join(REPO, "reports", "figures", "uc3_calibration_2019.png"), dpi=160)
    plt.close(fig)
    print("wrote uc3_calibration_2019.png / .csv; rows:", len(df))


if __name__ == "__main__":
    ridgecrest_figure()
    calibration_figure()
