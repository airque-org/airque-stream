"""Make the sketch basemap of one airport from OpenStreetMap (ODbL 1.0), for watch().

    python scripts/make_basemap.py EDDM

It asks the public Overpass API twice and writes src/airque_stream/basemaps/<ICAO>.json: runways,
taxiways, the three longest named rivers, motorways and the largest towns, simplified. Add the
airport to AIRPORTS in viewer.py too. --from reads a saved answer instead of asking again.
"""
from __future__ import annotations

import argparse
import json
import urllib.parse
import urllib.request
from math import cos, hypot, radians
from pathlib import Path

OVERPASS = "https://overpass-api.de/api/interpreter"
OUT = Path(__file__).resolve().parents[1] / "src" / "airque_stream" / "basemaps"
# Simplification tolerance in degrees of latitude.
TOLERANCE = {"runway": 0.00005, "taxiway": 0.0002, "river": 0.0012, "motorway": 0.0015}


def ask(query: str) -> list[dict]:
    body = urllib.parse.urlencode({"data": f"[out:json][timeout:150];{query}"}).encode()
    request = urllib.request.Request(OVERPASS, body, {"User-Agent": "airque-stream-basemap"})
    with urllib.request.urlopen(request, timeout=180) as response:
        return json.load(response)["elements"]


def download(icao: str) -> list[dict]:
    found = ask(f'nwr["aeroway"="aerodrome"]["icao"="{icao}"];out center;')
    if not found:
        raise SystemExit(f"OpenStreetMap has no aerodrome {icao}")
    centre = found[0].get("center", found[0])
    near, wide, towns = (f"(around:{r},{centre['lat']},{centre['lon']})" for r in (8000, 34000, 30000))
    return ask(f'(way["aeroway"~"^(runway|taxiway)$"]{near};way["waterway"="river"]{wide};'
               f'way["highway"="motorway"]{wide};node["place"~"^(city|town)$"]{towns};);out geom;')


def simplify(points: list, tolerance: float, east: float) -> list:
    if len(points) < 3:
        return points
    (x1, y1), (x2, y2) = points[0], points[-1]
    dx, dy = (x2 - x1) * east, y2 - y1
    length = hypot(dx, dy)

    def off(point):
        ax, ay = (point[0] - x1) * east, point[1] - y1
        return hypot(ax, ay) if length == 0 else abs(ax * dy - ay * dx) / length

    far = max(range(1, len(points) - 1), key=lambda i: off(points[i]))
    if off(points[far]) <= tolerance:
        return [points[0], points[-1]]
    return simplify(points[:far + 1], tolerance, east)[:-1] + simplify(points[far:], tolerance, east)


def basemap(elements: list[dict]) -> dict:
    ways = [e for e in elements if e["type"] == "way"]
    east = cos(radians(ways[0]["geometry"][0]["lat"]))

    def kind(way):
        tags = way.get("tags", {})
        return tags.get("aeroway") or ("river" if tags.get("waterway") else "motorway")

    lengths: dict[str, float] = {}
    for way in ways:
        name = way.get("tags", {}).get("name")
        if kind(way) == "river" and name:
            line = way["geometry"]
            lengths[name] = lengths.get(name, 0) + sum(
                hypot((b["lon"] - a["lon"]) * east, b["lat"] - a["lat"]) for a, b in zip(line, line[1:]))
    rivers = set(sorted(lengths, key=lambda n: (-lengths[n], n))[:3])

    layers: dict[str, list] = {name: [] for name in TOLERANCE}
    for way in ways:
        layer = kind(way)
        if layer not in layers or (layer == "river" and way["tags"].get("name") not in rivers):
            continue
        points = [(g["lon"], g["lat"]) for g in way["geometry"]]
        layers[layer].append([(round(x, 5), round(y, 5)) for x, y in simplify(points, TOLERANCE[layer], east)])

    def people(node):
        digits = "".join(c for c in str(node["tags"].get("population", "")) if c.isdigit())
        return int(digits or 0)

    towns = sorted((e for e in elements if e["type"] == "node" and e["tags"].get("name")),
                   key=lambda e: (-people(e), e["tags"]["name"]))[:14]
    return {"attribution": "© OpenStreetMap contributors, ODbL 1.0", "layers": layers,
            "places": [[t["tags"]["name"], t["lon"], t["lat"]] for t in towns]}


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("icao")
    parser.add_argument("--from", dest="saved", help="a saved Overpass answer (JSON) to use")
    args = parser.parse_args(argv)
    icao = args.icao.upper()
    if args.saved:
        elements = json.loads(Path(args.saved).read_text(encoding="utf-8"))["elements"]
    else:
        elements = download(icao)
    target = OUT / f"{icao}.json"
    text = json.dumps(basemap(elements), separators=(",", ":"), ensure_ascii=False)
    target.write_text(text + "\n", encoding="utf-8", newline="\n")
    print(f"{target.name}: {target.stat().st_size} bytes")


if __name__ == "__main__":
    main()
