#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Plot latency percentile curves written by `spsc_bench --csv DIR`.

HdrHistogram-style: x axis is 1/(1-percentile) on a log scale, so the tail (99.9 %, 99.99 %, ...)
is stretched out and visible; y axis is latency in ns (log).

    ./build/spsc_bench --mode latency --csv results/csv
    scripts/plot_latency.py results/csv --kind oneway -o oneway.png
    scripts/plot_latency.py results/csv --kind pingpong
"""
import argparse
import csv
import glob
import os
import sys


def load(path):
    xs, ys = [], []
    with open(path) as f:
        for row in csv.DictReader(f):
            p = float(row["percentile"])
            v = float(row["latency_ns"])
            if p >= 100.0:
                # 1/(1-p) is infinite at 100 %: draw the max just past the last real percentile
                x = xs[-1] * 2.0 if xs else 1.0
            else:
                x = 1.0 / (1.0 - p / 100.0)
            xs.append(x)
            ys.append(v)
    return xs, ys


def label_from(path, kind):
    base = os.path.basename(path)[len(kind) + 1:-4]  # strip "<kind>_" and ".csv"
    return base.replace("__", " ").replace("_", " ").strip()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dir", help="directory with CSVs from --csv")
    ap.add_argument("--kind", default="oneway", help="oneway | pingpong | idle (default: oneway)")
    ap.add_argument("-o", "--out", default=None, help="output PNG (default: <dir>/<kind>.png)")
    args = ap.parse_args()

    files = sorted(glob.glob(os.path.join(args.dir, f"{args.kind}_*.csv")))
    if not files:
        sys.exit(f"no {args.kind}_*.csv files in {args.dir}")
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        sys.exit("matplotlib is required:  pip install matplotlib")

    fig, ax = plt.subplots(figsize=(9, 5))
    xmax = 1.0
    for path in files:
        xs, ys = load(path)
        xmax = max(xmax, max(xs))
        ax.plot(xs, ys, label=label_from(path, args.kind), linewidth=1.8)
    ax.set_xscale("log")
    ax.set_yscale("log")
    names = ["0%", "90%", "99%", "99.9%", "99.99%", "99.999%", "99.9999%", "99.99999%"]
    ticks = [10.0 ** k for k in range(len(names)) if 10.0 ** k <= xmax]
    ax.set_xticks(ticks)
    ax.set_xticklabels(names[:len(ticks)])
    ax.set_xlabel("percentile")
    ax.set_ylabel("latency (ns)")
    ax.set_title(f"Latency distribution ({args.kind})")
    ax.grid(True, which="both", alpha=0.3)
    ax.legend()
    out = args.out or os.path.join(args.dir, f"{args.kind}.png")
    fig.tight_layout()
    fig.savefig(out, dpi=140)
    print("wrote", out)


if __name__ == "__main__":
    main()
