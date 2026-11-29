"""Small geography helpers. Distances are straight-line (haversine) times a road factor."""
from __future__ import annotations

import math

EARTH_KM = 6371.0088
# Bengaluru roads are not straight lines. 1.4 is an assumption, stated in the README.
ROAD_FACTOR = 1.4


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_KM * math.asin(math.sqrt(a))


def road_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    return haversine_km(lat1, lon1, lat2, lon2) * ROAD_FACTOR


def eta_min(km: float, speed_kmh: float) -> float:
    return 60.0 * km / max(speed_kmh, 1.0)


def step_towards(lat: float, lon: float, tlat: float, tlon: float, km: float) -> tuple[float, float, bool]:
    """Move up to `km` straight towards a target. Returns (lat, lon, arrived)."""
    d = haversine_km(lat, lon, tlat, tlon)
    if d <= km or d == 0:
        return tlat, tlon, True
    f = km / d
    return lat + (tlat - lat) * f, lon + (tlon - lon) * f, False
