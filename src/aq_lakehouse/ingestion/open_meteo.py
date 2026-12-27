"""Météo horaire historique (ERA5 via Open-Meteo, gratuit et sans clé) par ville.

Un fichier JSON brut par ville et par année :
``<dest>/city_key=<ville-pays>/<année>.json`` (format inchangé = couche Bronze).
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
import urllib.parse
import urllib.request

API = "https://archive-api.open-meteo.com/v1/archive"
HOURLY = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"


def download_city(city_key: str, lat: float, lon: float, start: dt.date, end: dt.date, dest_root: str) -> list[str]:
    paths = []
    for year in range(start.year, end.year + 1):
        s = max(start, dt.date(year, 1, 1))
        e = min(end, dt.date(year, 12, 31))
        out_dir = os.path.join(dest_root, f"city_key={city_key}")
        out = os.path.join(out_dir, f"{year}.json")
        q = urllib.parse.urlencode(
            {
                "latitude": round(lat, 4),
                "longitude": round(lon, 4),
                "start_date": s.isoformat(),
                "end_date": e.isoformat(),
                "hourly": HOURLY,
                "timezone": "GMT",
            }
        )
        with urllib.request.urlopen(f"{API}?{q}", timeout=120) as r:
            payload = json.load(r)
        os.makedirs(out_dir, exist_ok=True)
        with open(out, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
        paths.append(out)
        time.sleep(0.5)  # politesse envers l'API gratuite
    return paths


def city_key(city: str, country: str) -> str:
    """Même règle que ``silver_common.city_key`` (Spark) — un test garantit l'égalité."""
    import re
    import unicodedata

    s = unicodedata.normalize("NFKD", city).encode("ascii", "ignore").decode().lower()
    s = re.sub(r"[^0-9a-z]+", "-", s).strip("-")
    return f"{s}-{country.lower()}"


def cities_from_conf(conf_dir: str) -> dict[str, tuple[float, float]]:
    """Villes à couvrir = stations OpenAQ retenues + capteur(s) personnel(s), centroïde par ville."""
    import csv
    from collections import defaultdict

    pts: dict[str, list[tuple[float, float]]] = defaultdict(list)
    for name in ("openaq_locations.csv", "stations_personal.csv"):
        path = os.path.join(conf_dir, name)
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                city = r.get("locality") or r.get("city") or r.get("location_name")
                pts[city_key(city, r["country_code"])].append((float(r["latitude"]), float(r["longitude"])))
    return {k: (sum(p[0] for p in v) / len(v), sum(p[1] for p in v) / len(v)) for k, v in pts.items()}
