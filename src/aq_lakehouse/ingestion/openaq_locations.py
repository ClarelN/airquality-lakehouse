"""Découverte des stations OpenAQ d'une liste de pays via l'API v3 (clé gratuite).

Produit ``conf/openaq_locations.csv`` : le référentiel des stations (dimension),
qui sert aussi de liste de stations à télécharger depuis l'archive S3.
Créer une clé : https://explore.openaq.org/register → variable OPENAQ_API_KEY.
"""

from __future__ import annotations

import csv
import json
import time
import urllib.parse
import urllib.request

API = "https://api.openaq.org/v3/locations"
FIELDS = [
    "location_id",
    "location_name",
    "locality",
    "country_code",
    "country_name",
    "latitude",
    "longitude",
    "timezone",
    "provider",
    "is_monitor",
    "parameters",
    "datetime_first_utc",
    "datetime_last_utc",
]


def fetch_country(iso: str, api_key: str, limit: int = 1000) -> list[dict]:
    rows, page = [], 1
    while True:
        q = urllib.parse.urlencode({"iso": iso, "limit": limit, "page": page})
        req = urllib.request.Request(f"{API}?{q}", headers={"X-API-Key": api_key, "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            payload = json.load(r)
        res = payload.get("results", [])
        rows.extend(res)
        if len(res) < limit:
            return rows
        page += 1
        time.sleep(1.1)  # quota gratuit : ~60 requêtes/min


def to_row(loc: dict) -> dict:
    params = sorted({s["parameter"]["name"] for s in loc.get("sensors", [])})
    return {
        "location_id": loc["id"],
        "location_name": loc.get("name") or "",
        "locality": loc.get("locality") or "",
        "country_code": loc["country"]["code"],
        "country_name": loc["country"]["name"],
        "latitude": (loc.get("coordinates") or {}).get("latitude"),
        "longitude": (loc.get("coordinates") or {}).get("longitude"),
        "timezone": loc.get("timezone") or "",
        "provider": (loc.get("provider") or {}).get("name", ""),
        "is_monitor": str(loc.get("isMonitor", False)).lower(),
        "parameters": "|".join(params),
        "datetime_first_utc": ((loc.get("datetimeFirst") or {}).get("utc")) or "",
        "datetime_last_utc": ((loc.get("datetimeLast") or {}).get("utc")) or "",
    }


def select_locations(
    rows: list[dict], since_utc: str, required: str = "pm25", max_per_country: int | None = None
) -> list[dict]:
    """Garde les stations fixes ayant mesuré ``required`` après ``since_utc``.
    Limite optionnelle par pays (les stations les plus récemment actives d'abord)."""
    keep = [r for r in rows if required in r["parameters"].split("|") and r["datetime_last_utc"] >= since_utc]
    if max_per_country:
        by_c: dict[str, list[dict]] = {}
        for r in sorted(keep, key=lambda r: r["datetime_last_utc"], reverse=True):
            by_c.setdefault(r["country_code"], []).append(r)
        keep = [r for lst in by_c.values() for r in lst[:max_per_country]]
    return sorted(keep, key=lambda r: (r["country_code"], int(r["location_id"])))


def write_csv(rows: list[dict], path: str) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, FIELDS)
        w.writeheader()
        w.writerows(rows)


def read_location_ids(path: str) -> list[int]:
    with open(path, encoding="utf-8") as fh:
        return [int(r["location_id"]) for r in csv.DictReader(fh) if r.get("location_id")]
