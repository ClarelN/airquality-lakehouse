"""Téléchargement incrémental de l'archive publique OpenAQ (AWS Open Data).

- Accès anonyme en HTTPS (``https://openaq-data-archive.s3.amazonaws.com``) :
  pas de compte AWS, pas de clé, pas de coût.
- Listing S3 ``ListObjectsV2`` paginé par station/année/mois.
- Idempotent : un fichier déjà présent avec la même taille n'est pas re-téléchargé.
- Parallèle (threads) + reprises automatiques avec back-off exponentiel.
- Écrit un manifeste CSV (fichier, taille, statut) pour l'audit.

Uniquement la bibliothèque standard : fonctionne sur un PC Windows, dans la CI,
ou dans un notebook Databricks (écriture directe dans un Volume Unity Catalog).
"""

from __future__ import annotations

import csv
import datetime as dt
import os
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass

BUCKET_URL = "https://openaq-data-archive.s3.amazonaws.com"
PREFIX = "records/csv.gz"
_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
USER_AGENT = "aq-lakehouse/1.0 (portfolio data-engineering project)"


@dataclass(frozen=True)
class S3Object:
    key: str
    size: int


def _get(url: str, retries: int = 4, timeout: int = 60) -> bytes:
    last: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # réseau instable : on réessaie
            last = e
            time.sleep(2**attempt)
    raise RuntimeError(f"Échec après {retries} tentatives : {url} ({last})")


def list_objects(prefix: str) -> list[S3Object]:
    out: list[S3Object] = []
    token = None
    while True:
        params = {"list-type": "2", "prefix": prefix, "max-keys": "1000"}
        if token:
            params["continuation-token"] = token
        root = ET.fromstring(_get(f"{BUCKET_URL}/?{urllib.parse.urlencode(params)}"))
        for c in root.findall("s3:Contents", _NS):
            out.append(S3Object(c.find("s3:Key", _NS).text, int(c.find("s3:Size", _NS).text)))
        if root.findtext("s3:IsTruncated", namespaces=_NS) == "true":
            token = root.findtext("s3:NextContinuationToken", namespaces=_NS)
        else:
            return out


def month_range(start: dt.date, end: dt.date) -> list[tuple[int, int]]:
    months, y, m = [], start.year, start.month
    while (y, m) <= (end.year, end.month):
        months.append((y, m))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return months


def plan_downloads(location_ids: list[int], start: dt.date, end: dt.date, workers: int = 16) -> list[S3Object]:
    prefixes = [
        f"{PREFIX}/locationid={lid}/year={y}/month={m:02d}/"
        for lid in location_ids
        for (y, m) in month_range(start, end)
    ]
    objs: list[S3Object] = []
    with ThreadPoolExecutor(workers) as ex:
        for res in ex.map(list_objects, prefixes):
            objs.extend(res)
    # filtre fin au jour près (nom : location-<id>-YYYYMMDD.csv.gz)
    keep = []
    for o in objs:
        day = os.path.basename(o.key).split("-")[-1][:8]
        try:
            d = dt.datetime.strptime(day, "%Y%m%d").date()
        except ValueError:
            continue
        if start <= d <= end:
            keep.append(o)
    return keep


def _download_one(obj: S3Object, dest_root: str) -> tuple[str, int, str]:
    rel = obj.key[len(PREFIX) + 1 :]
    dest = os.path.join(dest_root, *rel.split("/"))
    if os.path.exists(dest) and os.path.getsize(dest) == obj.size:
        return rel, obj.size, "skipped"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    data = _get(f"{BUCKET_URL}/{urllib.parse.quote(obj.key)}")
    tmp = dest + ".part"
    with open(tmp, "wb") as fh:
        fh.write(data)
    os.replace(tmp, dest)  # écriture atomique : jamais de fichier à moitié écrit en landing
    return rel, len(data), "downloaded"


def download(
    location_ids: list[int], start: dt.date, end: dt.date, dest_root: str, workers: int = 16, dry_run: bool = False
) -> dict[str, int]:
    objs = plan_downloads(location_ids, start, end, workers)
    total = sum(o.size for o in objs)
    print(f"{len(objs):,} fichiers à synchroniser ({total / 1e6:,.1f} Mo compressés)")
    if dry_run:
        return {"planned": len(objs), "bytes": total}
    os.makedirs(dest_root, exist_ok=True)
    stats = {"downloaded": 0, "skipped": 0, "failed": 0}
    manifest = os.path.join(dest_root, f"_manifest_{dt.datetime.now():%Y%m%d_%H%M%S}.csv")
    with open(manifest, "w", newline="", encoding="utf-8") as mf, ThreadPoolExecutor(workers) as ex:
        w = csv.writer(mf)
        w.writerow(["file", "bytes", "status"])
        futures = {ex.submit(_download_one, o, dest_root): o for o in objs}
        for i, fut in enumerate(as_completed(futures), 1):
            try:
                rel, size, status = fut.result()
            except Exception as e:  # on continue : le manifeste garde la trace de l'échec
                rel, size, status = futures[fut].key, 0, f"failed: {e}"
            stats["failed" if status.startswith("failed") else status] += 1
            w.writerow([rel, size, status])
            if i % 500 == 0:
                print(f"  {i:,}/{len(objs):,} …")
    print(f"Terminé : {stats}")
    return stats
