#!/usr/bin/env python3
"""Measure what log compaction buys and draw it.

Runs TestMeasureCompactionSweep, which writes to a single node with and without
snapshots and then times loading it back from disk, saves the numbers to
bench/compaction.csv and draws docs/img/compaction.svg from that file. How full the
compacted log is at the end depends on where the last snapshot fell, so its size
varies from run to run.

    python3 bench/compaction.py          # measure, then draw
    python3 bench/compaction.py --draw   # redraw from the saved numbers
"""

import argparse
import csv
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "bench" / "compaction.csv"
FIGURE = ROOT / "docs" / "img" / "compaction.svg"
FIELDS = ["writes", "threshold", "log_bytes", "snapshot_bytes", "load_ms"]
ROW = re.compile(r"sweep," + ",".join([r"([\d.]+)"] * len(FIELDS)))


def measure(writes: str) -> None:
    run = subprocess.run(
        ["go", "test", "./internal/server/", "-run", "TestMeasureCompactionSweep", "-v", "-count=1",
         "-quorum.measure", f"-quorum.sweep={writes}", "-timeout", "30m"],
        cwd=ROOT, capture_output=True, text=True,
    )
    rows = ROW.findall(run.stdout)
    if run.returncode or not rows:
        sys.exit(f"the measurement failed:\n{run.stdout[-3000:]}\n{run.stderr[-3000:]}")
    with DATA.open("w", newline="") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(FIELDS)
        out.writerows(rows)


def nice_ticks(top: float) -> list[float]:
    step = 10 ** (len(str(int(top))) - 1)
    for part in (0.2, 0.25, 0.5, 1, 2):
        if top / (step * part) <= 5:
            step *= part
            break
    ticks = [0.0]
    while ticks[-1] < top:
        ticks.append(ticks[-1] + step)
    return ticks


def panel(x0: int, title: str, rows: list[dict], value, unit: str) -> list[str]:
    left, top, width, height = x0 + 62, 96, 360, 260
    xs = sorted({r["writes"] for r in rows})
    ticks = nice_ticks(max(value(r) for r in rows))

    def px(writes):
        return left + width * writes / xs[-1]

    def py(v):
        return top + height - height * v / ticks[-1]

    out = [f'<text x="{x0 + 14}" y="70" font-size="16" font-weight="bold">{title}</text>']
    for t in ticks:
        out.append(f'<line x1="{left}" y1="{py(t):.1f}" x2="{left + width}" y2="{py(t):.1f}" stroke="#e3e3e3"/>')
        out.append(f'<text x="{left - 8}" y="{py(t) + 4:.1f}" text-anchor="end" fill="#555">{t:g} {unit}</text>')
    for w in xs:
        out.append(f'<text x="{px(w):.1f}" y="{top + height + 20}" text-anchor="middle" fill="#555">{w // 1000}k</text>')
    out.append(f'<text x="{left + width / 2}" y="{top + height + 42}" text-anchor="middle" fill="#555">writes since the node was created</text>')

    for off, colour in ((True, "#c2410c"), (False, "#1d4ed8")):
        line = sorted((r for r in rows if (r["threshold"] == 0) == off), key=lambda r: r["writes"])
        points = " ".join(f"{px(r['writes']):.1f},{py(value(r)):.1f}" for r in line)
        out.append(f'<polyline points="{points}" fill="none" stroke="{colour}" stroke-width="2.5"/>')
        for r in line:
            out.append(f'<circle cx="{px(r["writes"]):.1f}" cy="{py(value(r)):.1f}" r="3.5" fill="{colour}"/>')
        last = line[-1]
        v = value(last)
        label = f"{v:.0f} {unit}" if v >= 10 else f"{v:.2g} {unit}"
        out.append(f'<text x="{px(last["writes"]):.1f}" y="{py(v) - 10:.1f}" text-anchor="end" fill="{colour}" font-weight="bold">{label}</text>')
    return out


def draw() -> None:
    with DATA.open() as f:
        rows = [{k: float(v) if k == "load_ms" else int(v) for k, v in r.items()} for r in csv.DictReader(f)]
    every = max(r["threshold"] for r in rows)
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1000" height="420" viewBox="0 0 1000 420" font-family="Helvetica, Arial, sans-serif" font-size="12">',
        '<rect width="1000" height="420" fill="#ffffff"/>',
        '<rect x="76" y="20" width="14" height="14" fill="#c2410c"/><text x="96" y="32" font-size="14">no compaction</text>',
        f'<rect x="232" y="20" width="14" height="14" fill="#1d4ed8"/><text x="252" y="32" font-size="14">snapshot every {every:,} entries</text>',
        *panel(0, "Bytes on disk, log plus snapshot", rows, lambda r: (r["log_bytes"] + r["snapshot_bytes"]) / 1e6, "MB"),
        *panel(500, "Time to load from disk on restart", rows, lambda r: r["load_ms"], "ms"),
        "</svg>",
    ]
    FIGURE.parent.mkdir(parents=True, exist_ok=True)
    FIGURE.write_text("\n".join(parts) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--draw", action="store_true", help="only redraw from bench/compaction.csv")
    parser.add_argument("--writes", default="10500,25500,50500,100500", help="write counts to measure")
    args = parser.parse_args()
    if not args.draw:
        measure(args.writes)
    draw()
    print(DATA.read_text(), end="")


if __name__ == "__main__":
    main()
