"""Rule 3: ground points within the ground circle, airborne points within the air circle."""
from __future__ import annotations

from math import asin, cos, radians, sin, sqrt

from ..config import Airport
from ..schemas import RawV1

REASONS = ("outside_ground_fence", "outside_air_fence")


def great_circle_m(lon, lat, lon0, lat0) -> float:
    a = (sin(radians(lat - lat0) / 2) ** 2
         + cos(radians(lat)) * cos(radians(lat0)) * sin(radians(lon - lon0) / 2) ** 2)
    return 12_742_000 * asin(sqrt(a))


def reach_m(airport: Airport) -> float:
    """Radius of the smallest circle round the air fence's centre that covers both fences."""
    air, ground = airport.air, airport.ground
    return max(air.radius_m, great_circle_m(ground.lon, ground.lat, air.lon, air.lat) + ground.radius_m)


def geofence_reason(airport: Airport, record: RawV1) -> str | None:
    point = record.point
    circle = airport.ground if point.ground else airport.air
    if great_circle_m(point.lon, point.lat, circle.lon, circle.lat) < circle.radius_m:
        return None
    return REASONS[0] if point.ground else REASONS[1]
