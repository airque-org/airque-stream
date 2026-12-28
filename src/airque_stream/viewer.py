"""watch(): a live map and aircraft list in a notebook (extra: airque-stream[notebook]).

A thin layer over stream_local: it builds the configuration, draws, and writes nothing to disk.
The aircraft list holds what StateV1 holds, so there is no callsign and no registration.
"""
from __future__ import annotations

import os
import secrets
import time
from math import cos, radians

from .adapters.live import SourceError
from .config import Airport, Circle, Config, Kafka, Rules, Source, Storage
from .local import stream_local
from .schemas import StateV1

AIRPORTS = {"EDDF": Airport(icao="EDDF", timezone="Europe/Berlin",
                            ground=Circle(lat=50.0333, lon=8.5706, radius_m=5000),
                            air=Circle(lat=50.027615, lon=8.545555, radius_m=30_000))}
TERMS = ("Data: adsb.fi (https://adsb.fi). Personal, non-commercial use only; do not store or redistribute it.\n"
         "A notebook may save its output: in Colab, Edit > Notebook settings > omit code cell output.")
REDRAW_S, KEEP_MS, TRAIL_POINTS = 5, 120_000, 60
COLOURS = {"air": "#2a78d6", "ground": "#eb6834"}
COLUMNS = ["#", "ID", "type", "class", "height m", "km/h", "heading", "climb m/s"]


def airport_config(airport: str, lat: float | None = None, lon: float | None = None,
                   timezone: str | None = None, radius_km: float = 30) -> Config:
    """The live adsb.fi configuration of one airport. Built-in airports need no position."""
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
    return Config(config_version=1, airport=where, source=Source(kind="live-adsbfi", poll_interval_s=5),
                  rules=Rules(max_disorder_ms=2000), kafka=Kafka(topic_prefix="live"),
                  storage=Storage(parquet=False))


class Board:
    """What is on screen: recent trails, a number per aircraft, and the figure drawn from them."""

    def __init__(self, airport: Airport):
        self.airport, self.status = airport, "starting"
        self.trails: dict[str, list[StateV1]] = {}
        self.numbers: dict[str, int] = {}

    def add(self, state: StateV1) -> None:
        trail = self.trails.setdefault(state.segment_id, [])
        trail.append(state)
        del trail[:-TRAIL_POINTS]

    def latest(self) -> list[StateV1]:
        """The newest point of each aircraft seen lately, in number order. Older trails are forgotten."""
        if self.trails:
            newest = max(trail[-1].t_ms for trail in self.trails.values())
            self.trails = {k: v for k, v in self.trails.items() if newest - v[-1].t_ms < KEEP_MS}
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

    def figure(self):
        from matplotlib import pyplot as plt

        latest, centre = self.latest(), self.airport.air
        figure, (axes, side) = plt.subplots(1, 2, figsize=(15, 8))
        for trail in self.trails.values():
            axes.plot([p.lon_deg for p in trail], [p.lat_deg for p in trail],
                      color=COLOURS[trail[-1].surface], linewidth=1)
        for state in latest:
            where = state.lon_deg, state.lat_deg
            axes.plot(*where, "o", color=COLOURS[state.surface], markersize=4)
            axes.annotate(str(self.numbers[state.aircraft_id]), where, xytext=(4, 4),
                          textcoords="offset points", fontsize=9)
        axes.plot(centre.lon, centre.lat, "k+", markersize=12)
        east = cos(radians(centre.lat))
        half_lat = centre.radius_m * 1.06 / 110_540
        half_lon = centre.radius_m * 1.06 / (111_320 * east)
        axes.set(xlim=(centre.lon - half_lon, centre.lon + half_lon),
                 ylim=(centre.lat - half_lat, centre.lat + half_lat), aspect=1 / east)
        axes.set_title(f"{self.airport.icao} live | {len(latest)} aircraft | source: {self.status}\n"
                       "Data: adsb.fi (https://adsb.fi)")
        side.axis("off")
        if latest:
            tall = min(1.0, 0.045 * (len(latest) + 1))
            table = side.table(cellText=[self.row(state) for state in latest], colLabels=COLUMNS,
                               bbox=[0, 1 - tall, 1, tall], cellLoc="center",
                               colWidths=[0.06, 0.09, 0.09, 0.18, 0.19, 0.11, 0.12, 0.14])
            table.auto_set_font_size(False)
            table.set_fontsize(9)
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
          show=None, transport=None, clock=time.time, sleep=time.sleep) -> None:
    """Show the airline aircraft around an airport, live, until `minutes` are over or you stop the cell.

    watch("EDDF")
    watch("EDDM", lat=48.3538, lon=11.7861, timezone="Europe/Berlin")

    The source is adsb.fi: personal, non-commercial use only. Nothing is written to disk. Without
    AIRQUE_PSEUDONYM_KEY a key is made for this call, so aircraft IDs differ between calls.
    `show` receives each figure (default: replace the notebook cell output).
    """
    cfg = airport_config(airport, lat, lon, timezone, radius_km)
    show = show or _notebook_show()   # fails here, before any request
    from matplotlib import pyplot as plt

    board, drawn = Board(cfg.airport), None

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

    name = cfg.privacy.key_env
    made = not os.environ.get(name)
    if made:
        os.environ[name] = secrets.token_hex(32)
    try:   # stream_local reads the key when it is called
        states = stream_local(cfg, on_status=on_status, transport=transport, clock=clock, sleep=sleep,
                              max_seconds=None if minutes is None else minutes * 60)
    finally:
        if made:
            del os.environ[name]

    print(TERMS)
    draw(force=True)
    try:
        for state in states:
            board.add(state)
            draw()
    except KeyboardInterrupt:
        print("stopped")
        return
    except SourceError as error:
        print(f"adsb.fi refused the request ({error}). Shared addresses, as in Colab, can be limited: "
              "try again later.")
        return
    draw(force=True)
    print(TERMS)   # the first one is gone once the cell output has been replaced
