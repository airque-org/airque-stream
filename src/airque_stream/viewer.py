"""watch() and stream(): live aircraft around an airport without writing a configuration.

Thin layers over stream_local: they build the configuration and write nothing to disk. stream() needs
airque-stream[live]; watch() draws in a notebook and needs airque-stream[notebook].
The aircraft list holds what StateV1 holds, so there is no callsign and no registration.
"""
from __future__ import annotations

import json
import os
import secrets
import sys
import time
from collections import namedtuple
from collections.abc import Iterator, Sequence
from importlib.resources import files
from math import atan2, cos, degrees, hypot, radians

from .adapters.live import PROVIDERS, SourceError
from .config import Airport, Circle, Config, Gap, Kafka, Rules, Source, Storage
from .local import stream_local
from .schemas import StateV1

LICENSE_URL = "https://opendatacommons.org/licenses/odbl/1-0/"   # ODbL 1.0
AIRPORTS = {"EDDF": Airport(icao="EDDF", timezone="Europe/Berlin",
                            ground=Circle(lat=50.0333, lon=8.5706, radius_m=5000),
                            air=Circle(lat=50.027615, lon=8.545555, radius_m=30_000)),
            "EDDM": Airport(icao="EDDM", timezone="Europe/Berlin",
                            ground=Circle(lat=48.353724, lon=11.786025, radius_m=5000),
                            air=Circle(lat=48.353724, lon=11.786025, radius_m=30_000))}
NOTEBOOK = "A notebook may save its output: in Colab, Edit > Notebook settings > omit code cell output."
# what watch() says and does for each source; `every` is its default seconds between requests
SOURCES = {
    "adsb.fi": {"kind": "live-adsbfi", "every": 5, "credit": "Data: adsb.fi (https://adsb.fi)",
                "terms": "Personal, non-commercial use only; do not store or redistribute it."},
    "adsb.lol": {"kind": "live-adsblol", "every": 10,
                 "credit": "Data: adsb.lol contributors (https://adsb.lol), ODbL 1.0",
                 "terms": "Keep this credit on anything you share; a database made from it stays ODbL 1.0:\n"
                          f"{LICENSE_URL}\n"
                          "Commercial use of the adsb.lol API needs their sponsorship (https://www.adsb.lol/sponsor).\n"
                          "Without ADSBLOL_API_KEY one address gets 500 requests a day."},
}
MAX_RADIUS_KM = 460               # the feeds answer for 250 nautical miles at most
REDRAW_S, GONE_MS = 5, 60_000     # redraw at most this often; an aircraft this long unheard leaves
COLOURS = {"air": "#e8710a", "ground": "#2b8a3e"}   # neither is near the blue of the rivers
MARKER_SIZE = {"air": 19, "ground": 14}
PAPER = "#ffffff"
# layer of a basemap -> colour, width; drawn in this order
LAYERS = {"river": ("#9cc3dd", 2.6), "motorway": ("#d3cfc4", 1.2), "taxiway": ("#b9b5aa", 0.6),
          "runway": ("#55534d", 3.2)}
SKETCH = (0.6, 120, 2)            # wobble of the basemap lines: scale, length, randomness
# Half an aircraft seen from above, nose to the north; the other half mirrors it.
_HALF = [(0, 10), (1.6, 8), (1.8, 2.8), (10, -1.6), (10, -4.2), (1.8, -1.8), (1.4, -6), (4.6, -8.4), (4.6, -10),
         (0, -8.8)]
PLANE = [(x / 10, y / 10) for x, y in _HALF + [(-x, y) for x, y in _HALF[-2:0:-1]] + [_HALF[0]]]
# Where a number goes, in points from its aircraft: the first that no close neighbour has taken.
NUMBER_AT = [(10, 6), (10, -14), (-20, 6), (-20, -14), (-4, 16), (-4, -24)]
COLUMNS = ["#", "ID", "type", "class", "height m", "km/h", "heading", "climb m/s"]


def airport_config(airport: str, lat: float | None = None, lon: float | None = None,
                   timezone: str | None = None, radius_km: float = 30, source: str = "adsb.lol",
                   every: float | None = None) -> Config:
    """The live configuration of one airport. Built-in airports need no position."""
    if source not in SOURCES:
        raise ValueError(f"source must be one of {', '.join(SOURCES)}")
    kind = SOURCES[source]["kind"]
    every = SOURCES[source]["every"] if every is None else every
    if every < PROVIDERS[kind].min_interval_s:
        raise ValueError(f"every must be at least {PROVIDERS[kind].min_interval_s} seconds for {source}")
    if not 0 < radius_km <= MAX_RADIUS_KM:
        raise ValueError(f"radius_km must be above 0 and at most {MAX_RADIUS_KM}")
    icao = airport.upper()
    given = [value is not None for value in (lat, lon, timezone)]
    if any(given):
        if not all(given):
            raise ValueError("give lat, lon and timezone together")
        where = Airport(icao=icao, timezone=timezone, ground=Circle(lat=lat, lon=lon, radius_m=5000),
                        air=Circle(lat=lat, lon=lon, radius_m=radius_km * 1000))
    elif icao in AIRPORTS:
        where = AIRPORTS[icao]
        where = where.model_copy(update={"air": Circle(lat=where.air.lat, lon=where.air.lon,
                                                       radius_m=radius_km * 1000)})
    else:
        raise ValueError(f"{icao} is not built in ({', '.join(AIRPORTS)}): give lat, lon and timezone")
    wait_ms = round(every * 2500)   # slow polling: one missed answer must not cut a track or look stale
    gap = Gap(ground=max(Gap().ground, wait_ms), air=max(Gap().air, wait_ms))
    return Config(config_version=1, airport=where,
                  source=Source(kind=kind, poll_interval_s=every, stale_after_ms=max(30_000, wait_ms)),
                  rules=Rules(max_disorder_ms=2000, max_gap_ms=gap), kafka=Kafka(topic_prefix="live"),
                  storage=Storage(parquet=False))


def _start(cfg: Config, **options) -> Iterator[StateV1]:
    """stream_local with a pseudonym key made for this call when the environment has none."""
    name = cfg.privacy.key_env
    made = not os.environ.get(name)
    if made:
        os.environ[name] = secrets.token_hex(32)
    try:   # stream_local reads the key when it is called
        return stream_local(cfg, **options)
    finally:
        if made:
            del os.environ[name]


def _refusal(source: str, error: SourceError) -> str:
    return (f"{source} refused the request ({error}). Shared addresses, as in Colab, can be limited: "
            "try again later.")


def _explained(states: Iterator[StateV1], source: str) -> Iterator[StateV1]:
    """The states, with a refusal explained on stderr on its way to the caller."""
    try:
        yield from states
    except SourceError as error:
        print(_refusal(source, error), file=sys.stderr)
        raise


def stream(airport: str = "EDDF", minutes: float | None = None, *, source: str = "adsb.lol",
           every: float | None = None, lat: float | None = None, lon: float | None = None,
           timezone: str | None = None, radius_km: float = 30, on_status=None, transport=None,
           clock=time.time, sleep=time.sleep, fields: Sequence[str] | None = None) -> Iterator:
    """Cleaned live states of the airline aircraft around an airport, one by one, for your own program.

    for s in stream("EDDF", every=30):
        send(s.model_dump(mode="json"))

    for kind, speed in stream("EDDF", fields=["type_code", "ground_speed_mps"]):
        print(kind, speed)

    Without `fields` each item is a StateV1. With `fields` it is a named tuple of just those, in your
    order: unpack it into your own variables, or read `item.type_code`, or take `item._asdict()`.

    The options mean what they mean in watch(); `minutes=None` runs until you stop it. A state arrives
    when it is final, so after the next request. The source's terms are printed to stderr. The default
    adsb.lol data is ODbL 1.0; adsb.fi allows personal, non-commercial use only, no storing or
    redistributing. Without AIRQUE_PSEUDONYM_KEY a key is made for this call, so aircraft IDs differ
    between calls. A refusal by the source is explained on stderr and raises
    airque_stream.adapters.live.SourceError.
    """
    if fields is not None:
        unknown = [name for name in fields if name not in StateV1.model_fields]
        if isinstance(fields, str) or not fields or unknown or len(set(fields)) != len(fields):
            raise ValueError(f"fields is a list of different names out of: {', '.join(StateV1.model_fields)}")
        picked = namedtuple("Picked", fields)
    cfg = airport_config(airport, lat, lon, timezone, radius_km, source, every)
    states = _explained(_start(cfg, on_status=on_status, transport=transport, clock=clock, sleep=sleep,
                               max_seconds=None if minutes is None else minutes * 60), source)
    print(f"{SOURCES[source]['credit']}. {SOURCES[source]['terms']}", file=sys.stderr)
    if fields is None:
        return states
    return (picked(*(getattr(state, name) for name in fields)) for state in states)


def load_basemap(icao: str) -> dict | None:
    """The sketch basemap that ships for this airport, or None (scripts/make_basemap.py makes them)."""
    if not (len(icao) == 4 and icao.isalpha()):
        return None
    source = files("airque_stream") / "basemaps" / f"{icao}.json"
    return json.loads(source.read_text(encoding="utf-8")) if source.is_file() else None


def plane_marker(heading: float):
    """The aircraft outline, turned to `heading` (degrees clockwise from north)."""
    from matplotlib.path import Path
    from matplotlib.transforms import Affine2D

    return Path(PLANE, closed=True).transformed(Affine2D().rotate_deg(-heading))


class Board:
    """What is on screen: recent trails, a number per aircraft, and the figure drawn from them."""

    def __init__(self, airport: Airport, trail_seconds: float = 120, source: str = "adsb.lol",
                 gone_ms: int = GONE_MS):
        self.airport, self.status = airport, "starting"
        self.credit, self.gone_ms = SOURCES[source]["credit"], gone_ms
        self.trail_ms, self.basemap = trail_seconds * 1000, load_basemap(airport.icao)
        self.trails: dict[str, list[StateV1]] = {}
        self.numbers: dict[str, int] = {}

    def add(self, state: StateV1) -> None:
        self.trails.setdefault(state.segment_id, []).append(state)

    def latest(self) -> list[StateV1]:
        """The newest point of each aircraft seen lately, in number order. What is old is forgotten:
        trail points past the trail length, and aircraft not heard of for gone_ms."""
        if self.trails:
            newest = max(trail[-1].t_ms for trail in self.trails.values())
            self.trails = {k: [p for p in v[:-1] if newest - p.t_ms <= self.trail_ms] + v[-1:]
                           for k, v in self.trails.items() if newest - v[-1].t_ms < self.gone_ms}
        found: dict[str, StateV1] = {}
        for trail in self.trails.values():
            last = trail[-1]
            if last.aircraft_id not in found or last.t_ms > found[last.aircraft_id].t_ms:
                found[last.aircraft_id] = last
        for name in found:
            self.numbers.setdefault(name, len(self.numbers) + 1)
        return sorted(found.values(), key=lambda s: self.numbers[s.aircraft_id])

    def row(self, state: StateV1) -> list:
        def text(value, form):
            return "-" if value is None else form.format(value)

        if state.surface == "ground":
            height = "ground"
        elif state.height_source_m is None:
            height = "-"
        else:   # the two bases differ: say which one this is
            basis = "GPS" if state.height_source_reference == "wgs84_ellipsoid" else "baro"
            height = f"{state.height_source_m:,.0f} {basis}"
        speed = None if state.ground_speed_mps is None else state.ground_speed_mps * 3.6
        return [self.numbers[state.aircraft_id], state.aircraft_id[-4:], state.type_code, state.aircraft_class,
                height, text(speed, "{:.0f}"), text(state.heading_deg_true, "{:.0f}"),
                text(state.vertical_rate_mps, "{:+.1f}")]

    def heading(self, state: StateV1) -> float:
        """The reported heading, else the direction of the last step, else north."""
        if state.heading_deg_true is not None:
            return state.heading_deg_true
        trail = self.trails.get(state.segment_id, [])
        if len(trail) < 2:
            return 0
        a, b = trail[-2], trail[-1]
        return degrees(atan2((b.lon_deg - a.lon_deg) * cos(radians(b.lat_deg)), b.lat_deg - a.lat_deg)) % 360

    def number_offsets(self, latest: list[StateV1]) -> list[tuple[int, int]]:
        """Numbers of aircraft that are close together go to different sides."""
        near, east = self.airport.air.radius_m * 0.05, cos(radians(self.airport.air.lat))
        placed: list[tuple[StateV1, int]] = []
        for state in latest:
            taken = {slot for other, slot in placed
                     if hypot((state.lon_deg - other.lon_deg) * 111_320 * east,
                              (state.lat_deg - other.lat_deg) * 110_540) < near}
            free = next((i for i in range(len(NUMBER_AT)) if i not in taken), 0)
            placed.append((state, free))
        return [NUMBER_AT[slot] for _, slot in placed]

    def _draw_basemap(self, axes) -> None:
        from matplotlib.collections import LineCollection

        for name, (colour, width) in LAYERS.items():
            lines = LineCollection(self.basemap["layers"][name], colors=colour, linewidths=width,
                                   capstyle="round", zorder=1)
            lines.set_sketch_params(*SKETCH)
            axes.add_collection(lines)
        (west, east_), (south, north) = axes.get_xlim(), axes.get_ylim()
        written: list[tuple[float, float]] = []
        for name, lon, lat in self.basemap["places"]:   # largest first
            x, y = (lon - west) / (east_ - west), (lat - south) / (north - south)
            if not (0.08 < x < 0.92 and 0.04 < y < 0.96):
                continue
            if any(abs(x - a) < 0.2 and abs(y - b) < 0.035 for a, b in written):
                continue
            written.append((x, y))
            axes.text(lon, lat, name, fontsize=9, color="#8a877e", ha="center", zorder=2)
        axes.text(0.99, 0.01, "Map " + self.basemap["attribution"], transform=axes.transAxes, fontsize=7,
                  color="#6b6a63", ha="right", va="bottom", zorder=6)

    def _draw_trails(self, axes) -> None:
        from matplotlib.collections import LineCollection
        from matplotlib.colors import to_rgb

        if not self.trails or not self.trail_ms:
            return
        newest = max(trail[-1].t_ms for trail in self.trails.values())
        pieces, colours = [], []
        for trail in self.trails.values():
            for a, b in zip(trail, trail[1:]):   # the older a piece, the fainter
                age = min(1.0, (newest - b.t_ms) / self.trail_ms)
                pieces.append([(a.lon_deg, a.lat_deg), (b.lon_deg, b.lat_deg)])
                colours.append((*to_rgb(COLOURS[b.surface]), 0.75 - 0.65 * age))
        axes.add_collection(LineCollection(pieces, colors=colours, linewidths=1.8, zorder=3))

    def figure(self):
        from matplotlib import pyplot as plt

        latest, centre = self.latest(), self.airport.air
        figure, (axes, side) = plt.subplots(1, 2, figsize=(16, 9), facecolor=PAPER,
                                    gridspec_kw={"width_ratios": [1.35, 1]})
        figure.subplots_adjust(left=0.01, right=0.99, top=0.93, bottom=0.02, wspace=0.03)
        axes.set_facecolor(PAPER)
        east = cos(radians(centre.lat))
        half_lat = centre.radius_m * 1.06 / 110_540
        half_lon = centre.radius_m * 1.06 / (111_320 * east)
        axes.set(xlim=(centre.lon - half_lon, centre.lon + half_lon),
                 ylim=(centre.lat - half_lat, centre.lat + half_lat), aspect=1 / east)
        if self.basemap:
            self._draw_basemap(axes)
            axes.set(xticks=[], yticks=[])
        else:
            axes.plot(centre.lon, centre.lat, "k+", markersize=12)
        self._draw_trails(axes)
        for state, offset in zip(latest, self.number_offsets(latest)):
            where, colour = (state.lon_deg, state.lat_deg), COLOURS[state.surface]
            axes.plot(*where, linestyle="", marker=plane_marker(self.heading(state)),
                      markersize=MARKER_SIZE[state.surface], color=colour, markeredgecolor="white",
                      markeredgewidth=0.6, zorder=4)
            axes.annotate(str(self.numbers[state.aircraft_id]), where, xytext=offset, textcoords="offset points",
                          fontsize=9, fontweight="bold", color=colour, zorder=5, annotation_clip=True)
        axes.set_title(f"{self.airport.icao} live | {len(latest)} aircraft | source: {self.status}\n"
                       f"{self.credit}")
        side.axis("off")
        if latest:
            tall = min(1.0, 0.045 * (len(latest) + 1))
            table = side.table(cellText=[self.row(state) for state in latest], colLabels=COLUMNS,
                               bbox=[0, 1 - tall, 1, tall], cellLoc="center",
                               colWidths=[0.06, 0.09, 0.09, 0.18, 0.19, 0.11, 0.12, 0.14])
            table.auto_set_font_size(False)
            table.set_fontsize(9)
            for (row, column), cell in table.get_celld().items():
                if row and column == 0:   # the number in the colour of its aircraft
                    cell.get_text().set_color(COLOURS[latest[row - 1].surface])
                    cell.get_text().set_fontweight("bold")
        else:
            side.text(0.5, 0.95, "waiting for aircraft...", ha="center", va="top")
        return figure


def _notebook_show():
    """A function that replaces the cell output with a figure."""
    try:
        from IPython import get_ipython
        from IPython.display import clear_output, display
    except ImportError:
        get_ipython = None
    if get_ipython is None or get_ipython() is None:
        raise RuntimeError("watch() draws in a notebook (Colab, Jupyter). In a script, use stream_local().")

    def show(figure):
        clear_output(wait=True)
        display(figure)

    return show


def watch(airport: str = "EDDF", minutes: float | None = 5, *, lat: float | None = None,
          lon: float | None = None, timezone: str | None = None, radius_km: float = 30,
          trail_seconds: float = 120, source: str = "adsb.lol", every: float | None = None, show=None, transport=None, clock=time.time, sleep=time.sleep) -> None:
    """Show the airline aircraft around an airport, live, until `minutes` are over or you stop the cell.

    watch("EDDF")                    # EDDF and EDDM are built in, with a sketch basemap
    watch("EDDM", radius_km=10)      # closer
    watch("EGLL", lat=51.4706, lon=-0.4619, timezone="Europe/London")

    watch("EDDF", source="adsb.fi")  # personal, non-commercial use only
    watch("EDDF", every=15)          # seconds between requests

    `radius_km` is how far around the airport to look (at most 460).
    `trail_seconds` is how much of each track stays on screen (0: none).
    `source` is "adsb.lol" (default: ODbL 1.0; 500 requests a day without ADSBLOL_API_KEY) or
    "adsb.fi" (personal, non-commercial use only). `every` defaults to 10 s for adsb.lol (at least 10)
    and 5 s for adsb.fi (at least 2).

    Nothing is written to disk. Without
    AIRQUE_PSEUDONYM_KEY a key is made for this call, so aircraft IDs differ between calls.
    `show` receives each figure (default: replace the notebook cell output).
    """
    cfg = airport_config(airport, lat, lon, timezone, radius_km, source, every)
    if trail_seconds < 0:
        raise ValueError("trail_seconds must not be negative")
    show = show or _notebook_show()   # fails here, before any request
    from matplotlib import pyplot as plt

    wait_ms = round(cfg.source.poll_interval_s * 2500)
    board, drawn = Board(cfg.airport, trail_seconds, source, max(GONE_MS, wait_ms)), None
    terms = f"{SOURCES[source]['credit']}. {SOURCES[source]['terms']}\n{NOTEBOOK}"

    def draw(force=False):
        nonlocal drawn
        if not force and drawn is not None and clock() - drawn < REDRAW_S:
            return
        drawn = clock()
        figure = board.figure()
        show(figure)
        plt.close(figure)

    def on_status(event):   # heartbeats also redraw, so an empty or stale source is visible
        board.status = event.status
        draw()

    states = _start(cfg, on_status=on_status, transport=transport, clock=clock, sleep=sleep,
                    max_seconds=None if minutes is None else minutes * 60)

    print(terms)
    draw(force=True)
    try:
        for state in states:
            board.add(state)
            draw()
    except KeyboardInterrupt:
        print("stopped")
        return
    except SourceError as error:
        print(_refusal(source, error))
        return
    draw(force=True)
    print(terms)   # the first one is gone once the cell output has been replaced
