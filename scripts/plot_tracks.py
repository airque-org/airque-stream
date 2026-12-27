"""Draw the kept tracks around the airport as a PNG.

Install: pip install ".[plot]" for the synthetic sample, pip install ".[plot,parquet]" for --parquet.

Only states are drawn, so nothing about a dropped record can show. No aircraft is labelled, and there
is no base map. A line joins two points only if they share a segment_id.

    python scripts/plot_tracks.py --out tracks.png                      # the synthetic sample
    python scripts/plot_tracks.py --parquet out/state/<file> --out tracks.png
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from math import cos, radians

from airque_stream import load_config, stream_local
from airque_stream.accounting import segments
from airque_stream.demo import demo_config

COLOURS = {"air": "#2a78d6", "ground": "#eb6834"}   # blue and orange: distinct with colour blindness too
NAMES = {"air": "airborne", "ground": "on the ground"}
CREDITS = {"synthetic": "SYNTHETIC: invented records, not real traffic",
           "adsb.lol": "Data: adsb.lol contributors, ODbL 1.0"}
INK, MUTED, SURFACE = "#1a1a19", "#6b6a63", "#fcfcfb"


def read_states(parquet: str | None, cfg) -> list[dict]:
    if not parquet:
        if cfg.source.kind != "synthetic":
            raise SystemExit("without --parquet only the synthetic sample can be drawn")
        return [state.model_dump() for state in stream_local(cfg)]
    try:
        import pyarrow.parquet as pq
    except ImportError:
        raise SystemExit('--parquet needs pyarrow: pip install ".[plot,parquet]"') from None

    return pq.read_table(parquet).to_pylist()


def when(states: list[dict]) -> str:
    """The UTC date and times covered, widened to whole minutes."""
    first = min(s["t_ms"] for s in states) // 60_000 * 60
    last = -(-max(s["t_ms"] for s in states) // 60_000) * 60
    a, b = (datetime.fromtimestamp(t, timezone.utc) for t in (first, last))
    end = f"{b:%H:%M}" if a.date() == b.date() else f"{b:%Y-%m-%d %H:%M}"
    return f"{a:%Y-%m-%d}, {a:%H:%M}–{end} UTC"


def plot(states: list[dict], airport, out: str) -> None:
    import matplotlib

    matplotlib.use("Agg")
    from matplotlib import pyplot as plt
    from matplotlib.collections import LineCollection
    from matplotlib.lines import Line2D

    if not states:
        raise SystemExit("no states to draw")
    if {s["airport"] for s in states} != {airport.icao}:
        raise SystemExit(f"the states are not all of {airport.icao}: pass the matching --config")
    sources = sorted({s["source"] for s in states})
    if set(sources) - set(CREDITS):
        raise SystemExit(f"no credit line is recorded for source: {', '.join(sources)}")

    centre, radius = airport.air, airport.air.radius_m / 1000   # the circle the air fence uses
    east = 111.320 * cos(radians(centre.lat))

    def km(point):
        return (point["lon_deg"] - centre.lon) * east, (point["lat_deg"] - centre.lat) * 110.574

    lines, dots = {"air": [], "ground": []}, {"air": [], "ground": []}
    for points in segments(states).values():
        surface = points[0]["surface"]   # one per segment: a change of surface starts a new one
        if len(points) > 1:
            lines[surface].append([km(p) for p in points])
        else:
            dots[surface].append(km(points[0]))

    plt.rcParams.update({"font.size": 15, "text.color": INK, "axes.labelcolor": INK, "axes.edgecolor": MUTED,
                         "xtick.color": MUTED, "ytick.color": MUTED})
    figure, axes = plt.subplots(figsize=(8, 9.6), dpi=120, facecolor=SURFACE)
    figure.subplots_adjust(left=0.11, right=0.97, top=0.89, bottom=0.23)
    axes.set_facecolor(SURFACE)
    axes.add_patch(plt.Circle((0, 0), radius, fill=False, color=MUTED, linestyle="--", linewidth=1.2))
    for surface, colour in COLOURS.items():
        axes.add_collection(LineCollection(lines[surface], colors=colour, linewidths=1.6))
        if dots[surface]:
            axes.scatter(*zip(*dots[surface]), s=12, color=colour, linewidths=0)
    axes.plot(0, 0, marker="+", color=INK, markersize=14, markeredgewidth=1.8, zorder=5)
    axes.set(xlim=(-radius * 1.06, radius * 1.06), ylim=(-radius * 1.06, radius * 1.06), aspect="equal",
             xlabel="km east of the airport centre", ylabel="km north of the airport centre")
    for spine in ("top", "right"):
        axes.spines[spine].set_visible(False)

    synthetic = sources == ["synthetic"]
    figure.text(0.5, 0.965, f"Kept tracks around {airport.icao}" + (" (SYNTHETIC)" if synthetic else ""),
                ha="center", fontsize=19, fontweight="bold")
    figure.text(0.5, 0.925, when(states), ha="center", fontsize=15)
    keys = [Line2D([], [], color=colour, linewidth=3, label=NAMES[surface]) for surface, colour in COLOURS.items()]
    keys += [Line2D([], [], color=MUTED, linestyle="--", label=f"{radius:g} km from the centre"),
             Line2D([], [], color=INK, marker="+", linestyle="", markersize=12, label="airport centre"),
             Line2D([], [], color=MUTED, marker="o", linestyle="", label="a segment of one point")]
    figure.legend(handles=keys, loc="lower center", bbox_to_anchor=(0.5, 0.04), ncols=2, frameon=False)
    figure.text(0.5, 0.018, "; ".join(CREDITS[s] for s in sources), ha="center", fontsize=14)
    figure.savefig(out, facecolor=SURFACE, metadata={"Software": None})
    plt.close(figure)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--parquet", help="state file written by `airque-stream sink` (default: synthetic sample)")
    parser.add_argument("--config", help="YAML file of the airport (default: EDDF, synthetic)")
    parser.add_argument("--out", required=True, help="PNG file to write")
    args = parser.parse_args(argv)
    cfg = load_config(args.config) if args.config else demo_config()
    plot(read_states(args.parquet, cfg), cfg.airport, args.out)


if __name__ == "__main__":
    main()
