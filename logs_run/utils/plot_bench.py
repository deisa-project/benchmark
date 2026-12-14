#!/usr/bin/env python3
"""Compare Dask vs Ray for each benchmark dataset.

One figure per dataset, one panel, linear scale. Each successful execution is
shown as its own series (Ray runs are split by scheduling mode when present).
"""

import csv
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

BASE = os.path.dirname(os.path.abspath(__file__))

CONFIGS = [
    {
        "run_name": "big_grid",
        "place": "2 nodes",
        "path": os.path.join(BASE, "big_grid", "results_gys_compress.csv"),
        "out": os.path.join(BASE, "big_grid", "big_grid_dask_vs_ray.png"),
    },
    {
        "run_name": "big_grid2",
        "place": "2 nodes",
        "path": os.path.join(BASE, "big_grid2", "results_gys_compress.csv"),
        "out": os.path.join(BASE, "big_grid2", "big_grid2_dask_vs_ray.png"),
    },
    {
        "run_name": "32 nodes",
        "place": "50 iterations",
        "paths": [
            os.path.join(BASE, "32_nodes", "dask_50it", "results_gys_compress.csv"),
            os.path.join(BASE, "32_nodes", "ray_50it", "results_gys_compress.csv"),
        ],
        # Ray runs are split by scheduling mode in big_grid; here there is only
        # one Ray run, so merge them back into a single "Ray" series.
        "normalize_ray": True,
        "out": os.path.join(BASE, "32_nodes", "32_nodes_50it_dask_vs_ray.png"),
    },
]

METRICS = [
    "time_pycall",
    "time_simulation_init",
    "time_bridge_init",
    "time_full_simulation",
    "time_analytics",
    "time_hyperblock",
    "time_checkpoint",
    "time_diagnostics",
    "time_total",
]

LABELS = {
    "time_pycall": "pycall",
    "time_simulation_init": "simulation\ninit",
    "time_bridge_init": "bridge\ninit",
    "time_full_simulation": "full\nsimulation",
    "time_analytics": "analytics",
    "time_hyperblock": "hyperblock",
    "time_checkpoint": "checkpoint",
    "time_diagnostics": "diagnostics",
    "time_total": "total",
}

# display order, label and colour per series key
STYLE = {
    "dask": ("Dask", "#2E75B6"),
    "ray": ("Ray", "#2E8B57"),
    "ray-0": ("Ray — local scheduling", "#2E8B57"),
    "ray-1": ("Ray — distributed scheduling", "#8CCF8C"),
}
ORDER = ["dask", "ray", "ray-0", "ray-1"]

plt.rcParams.update({"font.size": 11, "axes.grid": True, "grid.alpha": 0.3})


def num(row, key):
    try:
        return float(row.get(key, ""))
    except (TypeError, ValueError):
        return np.nan


def load(path, normalize_ray=False):
    """Return (series, meta) for one dataset.

    ``path`` may be a single CSV path or a list of CSV paths (one per run
    folder). ``normalize_ray`` collapses ray-0/ray-1 into a single "ray" key.

    series: ordered list of dicts {key, label, color, exec_id, values}
    Rows without timings (failed runs) are skipped and reported in meta.
    """
    paths = [path] if isinstance(path, (str, bytes)) else list(path)
    rows = []
    for p in paths:
        rows.extend(csv.DictReader(open(p)))
    found = {}
    meta = {"skipped": [], "grid": "?", "nodes": "?", "mpi_ranks": "?", "nbiter": "?"}

    for row in rows:
        backend = row.get("vars.deisa_version", "").strip().lower()
        if not backend:
            continue
        mode = row.get("vars.deisa_mode", "").strip().lower()
        if normalize_ray:
            key = backend
        else:
            key = mode if (backend == "ray" and mode.startswith("ray")) else backend

        vals = {m: num(row, "metrics." + m) for m in METRICS}
        if np.isnan(vals["time_total"]):
            meta["skipped"].append(
                (key, row.get("execution.execution_id", "?"),
                 row.get("metadata.executor_status", ""))
            )
            continue
        if key in found:  # keep the first successful run of a series
            continue

        found[key] = {
            "key": key,
            "label": STYLE.get(key, (key, "#888888"))[0],
            "color": STYLE.get(key, (key, "#888888"))[1],
            "exec_id": row.get("execution.execution_id", "?"),
            "values": vals,
        }
        if meta["nodes"] == "?":
            meta.update(
                grid=f"{row.get('vars.x_ncells', '?')}x{row.get('vars.y_ncells', '?')}",
                nodes=row.get("vars.nodes", "?"),
                mpi_ranks=row.get("vars.mpi_ranks", "?"),
                nbiter=row.get("vars.nbiter", "?"),
            )

    order = {k: i for i, k in enumerate(ORDER)}
    series = sorted(found.values(), key=lambda s: order.get(s["key"], 99))
    return series, meta


def fmt(v):
    if np.isnan(v):
        return "n/a"
    if v >= 100:
        return f"{v:.0f}"
    if v >= 10:
        return f"{v:.1f}"
    if v >= 1:
        return f"{v:.2f}"
    return f"{v:.3f}"


def make_figure(run_name, place, path, out_png, normalize_ray=False):
    series, meta = load(path, normalize_ray=normalize_ray)
    if not series:
        raise SystemExit(f"{run_name}: no successful run found")

    print(f"\n=== {run_name} ({place}) ===")
    for key, exec_id, status in meta["skipped"]:
        print(f"  skipped {key} run exec_{exec_id} ({status}, no metrics)")

    header = f"{'metric':24s}" + "".join(f"{s['label'][:18]:>20s}" for s in series)
    print(header)
    for m in METRICS:
        line = f"{m:24s}"
        for s in series:
            line += f"{s['values'][m]:20.3f}"
        print(line)

    n = len(series)
    group_spacing = 1.55
    width = 0.55 if n <= 2 else 1.30 / n

    x = np.arange(len(METRICS)) * group_spacing
    ymax = max(max(s["values"][m] for m in METRICS) for s in series)

    fig, ax = plt.subplots(figsize=(16, 7.5))

    for i, s in enumerate(series):
        vals = [s["values"][m] for m in METRICS]
        bars = ax.bar(
            x + (i - (n - 1) / 2) * width,
            vals,
            width,
            label=s["label"],
            color=s["color"],
            edgecolor="black",
            linewidth=0.6,
        )
        for b, v in zip(bars, vals):
            if np.isnan(v):
                continue
            ax.text(
                b.get_x() + b.get_width() / 2,
                v + ymax * 0.012,
                fmt(v),
                ha="center",
                va="bottom",
                fontsize=9.5,
            )

    ax.set_ylabel("time (s)")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[m] for m in METRICS])
    ax.set_xlim(x[0] - 0.95, x[-1] + 0.95)
    ax.set_ylim(0, ymax * 1.14)
    ax.set_title("All phases (linear scale)", fontsize=14, fontweight="bold")
    ax.legend(ncol=n, loc="upper left", frameon=True, fontsize=11)

    fig.suptitle(
        f"{run_name} — {place}: Dask vs Ray",
        fontsize=19,
        fontweight="bold",
        y=0.99,
    )
    fig.text(
        0.5, 0.947,
        f"Gysela in-situ — {meta['grid']} grid, {meta['nodes']} nodes, "
        f"{meta['mpi_ranks']} MPI ranks, {meta['nbiter']} iterations",
        ha="center",
        va="top",
        fontsize=12,
        color="#444444",
    )

    fig.tight_layout(rect=(0, 0, 1, 0.925))
    fig.savefig(out_png, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"wrote {out_png}")
    return series


for cfg in CONFIGS:
    path = cfg.get("paths", cfg.get("path"))
    series = make_figure(
        cfg["run_name"], cfg["place"], path, cfg["out"],
        normalize_ray=cfg.get("normalize_ray", False),
    )

    # -------------------------------------------------------- summary table
    out_csv = os.path.join(
        os.path.dirname(cfg["out"]), "dask_vs_ray_summary.csv"
    )
    with open(out_csv, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["dataset", "nodes", "execution", "metric"]
                   + [s["key"] for s in series])
        for m in METRICS:
            w.writerow([cfg["run_name"], cfg["place"], "", m]
                       + [f"{s['values'][m]:.4f}" for s in series])
        w.writerow([])
        w.writerow(["ratio vs dask"])
        for m in METRICS:
            d = series[0]["values"][m]
            w.writerow([cfg["run_name"], cfg["place"], "", m]
                       + [f"{s['values'][m] / d:.3f}" if d else "" for s in series])
    print(f"wrote {out_csv}")
