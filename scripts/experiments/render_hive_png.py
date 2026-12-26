"""Render saved Hive beeline transcript (TSV) as a terminal-style PNG.

Usage:
  python render_hive_png.py --out reports/figures/hive_x.png --title "..." \
      --sql "SELECT ..." --tsv reports/data/x.tsv [--tsv more.tsv] [--note "..."]
"""
from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def fmt_tsv(path: str, max_rows: int = 60) -> list[str]:
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    rows = [ln.split("\t") for ln in lines if ln.strip()]
    if not rows:
        return ["(empty)"]
    ncol = max(len(r) for r in rows)
    rows = [r + [""] * (ncol - len(r)) for r in rows]
    widths = [max(len(r[c]) for r in rows) for c in range(ncol)]
    out = []
    for i, r in enumerate(rows):
        out.append("  ".join(r[c].ljust(widths[c]) for c in range(ncol)).rstrip())
        if i == 0:
            out.append("  ".join("-" * w for w in widths))
    if len(rows) - 1 > max_rows:
        out = out[: max_rows + 2] + [f"... ({len(rows) - 1 - max_rows} more rows in file)"]
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--title", required=True)
    ap.add_argument("--sql", default="")
    ap.add_argument("--tsv", action="append", default=[])
    ap.add_argument("--note", default="")
    ap.add_argument("--max-rows", type=int, default=40)
    a = ap.parse_args()

    prompt = "beeline> "
    cmd = "docker exec docker-hiveserver2-1 /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true --outputformat=tsv2"
    body: list[tuple[str, str]] = []
    body.append(("bar", f"  Hive evidence — {a.title}  (beeline transcript, saved output)"))
    if a.sql:
        for i, ln in enumerate(a.sql.strip().splitlines()):
            body.append(("prompt" if i == 0 else "plain", (prompt if i == 0 else " " * len(prompt)) + ln))
    for idx, t in enumerate(a.tsv):
        if len(a.tsv) > 1:
            body.append(("dim", f"--- {Path(t).name} ---"))
        for ln in fmt_tsv(t, a.max_rows):
            body.append(("plain", ln))
        body.append(("dim", "(output saved by the script to reports/data/; errors and SLF4J warnings stripped)"))
    if a.note:
        body.append(("dim", a.note))

    max_len = max(len(s) for _, s in body + [("plain", cmd)])
    line_h = 0.225
    height = max(2.0, 0.55 + line_h * len(body) * 0.95)
    width = max(9.0, min(22.0, max_len * 0.076 + 0.7))
    fig = plt.figure(figsize=(width, height), dpi=140, facecolor="#1e1e1e")
    fig.patch.set_facecolor("#1e1e1e")
    y = 1.0 - 0.35 / height
    dy = line_h / height
    for kind, text in body:
        color = {"bar": "#dcdcaa", "prompt": "#9cdcfe", "dim": "#808080", "plain": "#e6e6e6"}[kind]
        weight = "bold" if kind == "bar" else "normal"
        fig.text(0.012, y, text[:400], color=color, family="monospace", fontsize=8.2,
                 va="top", ha="left", weight=weight)
        y -= dy
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(a.out, facecolor=fig.get_facecolor(), bbox_inches="tight", pad_inches=0.18)
    plt.close(fig)
    print("wrote", a.out)


if __name__ == "__main__":
    main()
