"""CLI d'ingestion vers la zone d'atterrissage (landing).

Exemples (PowerShell / bash, depuis la racine du dépôt) :

    # 1) Référentiel des stations africaines (clé API OpenAQ gratuite)
    python scripts/ingest_sources.py discover --since 2024-01-01 --max-per-country 15

    # 2) Archive OpenAQ (S3 public) pour ces stations, 2 ans
    python scripts/ingest_sources.py openaq --start 2024-01-01 --end 2025-12-31 --dest landing/openaq

    # 3) Météo horaire des villes correspondantes
    python scripts/ingest_sources.py weather --start 2024-01-01 --end 2025-12-31 --dest landing/weather

Puis envoyer ``landing/`` dans le Volume Databricks (voir docs/GUIDE_DATABRICKS.md) :
    databricks fs cp -r landing dbfs:/Volumes/workspace/aq_bronze/landing --overwrite
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))

from aq_lakehouse.ingestion import open_meteo, openaq_archive, openaq_locations  # noqa: E402

CONF = os.path.join(ROOT, "conf")


def _date(s: str) -> dt.date:
    return dt.date.fromisoformat(s)


def cmd_discover(a):
    key = a.api_key or os.environ.get("OPENAQ_API_KEY")
    if not key:
        sys.exit(
            "Clé manquante : créez-la sur https://explore.openaq.org/register puis "
            "définissez OPENAQ_API_KEY (ou --api-key)."
        )
    with open(os.path.join(CONF, "openaq_countries.csv"), encoding="utf-8") as fh:
        isos = [r["iso"] for r in csv.DictReader(fh)]
    rows = []
    for iso in isos:
        found = [openaq_locations.to_row(x) for x in openaq_locations.fetch_country(iso, key)]
        print(f"{iso}: {len(found)} stations")
        rows.extend(found)
    keep = openaq_locations.select_locations(rows, a.since, "pm25", a.max_per_country)
    out = os.path.join(CONF, "openaq_locations.csv")
    openaq_locations.write_csv(keep, out)
    print(f"{len(keep)} stations retenues → {out}")


def cmd_openaq(a):
    ids = openaq_locations.read_location_ids(os.path.join(CONF, "openaq_locations.csv"))
    if a.limit:
        ids = ids[: a.limit]
    if not ids:
        sys.exit("conf/openaq_locations.csv est vide : lancez d'abord la commande 'discover'.")
    print(f"{len(ids)} stations, du {a.start} au {a.end}")
    openaq_archive.download(ids, _date(a.start), _date(a.end), a.dest, a.workers, a.dry_run)


def cmd_weather(a):
    for key, (lat, lon) in sorted(open_meteo.cities_from_conf(CONF).items()):
        print(f"{key}: ({lat:.3f}, {lon:.3f})")
        open_meteo.download_city(key, lat, lon, _date(a.start), _date(a.end), a.dest)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sp = p.add_subparsers(dest="cmd", required=True)

    d = sp.add_parser("discover", help="Lister les stations OpenAQ des pays de conf/openaq_countries.csv")
    d.add_argument("--api-key")
    d.add_argument("--since", default="2024-01-01", help="Station active après cette date (UTC)")
    d.add_argument("--max-per-country", type=int, default=15)
    d.set_defaults(func=cmd_discover)

    o = sp.add_parser("openaq", help="Télécharger l'archive S3 OpenAQ")
    o.add_argument("--start", required=True)
    o.add_argument("--end", required=True)
    o.add_argument("--dest", default=os.path.join(ROOT, "landing", "openaq"))
    o.add_argument("--workers", type=int, default=16)
    o.add_argument("--limit", type=int, help="N premières stations seulement (test)")
    o.add_argument("--dry-run", action="store_true")
    o.set_defaults(func=cmd_openaq)

    w = sp.add_parser("weather", help="Télécharger la météo Open-Meteo par ville")
    w.add_argument("--start", required=True)
    w.add_argument("--end", required=True)
    w.add_argument("--dest", default=os.path.join(ROOT, "landing", "weather"))
    w.set_defaults(func=cmd_weather)

    a = p.parse_args(argv)
    a.func(a)


if __name__ == "__main__":
    main()
