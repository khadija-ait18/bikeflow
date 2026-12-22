#!/usr/bin/env python3
"""Instantané du flux GBFS station_information de Citi Bike.

Usage :
    python scripts/download_gbfs.py            # → data/raw/gbfs/station_information_<horodatage>.json

L'URL est lue dans le catalogue officiel (gbfs.json, data.en.feeds, name=station_information)
pour suivre un éventuel changement d'adresse (voir docs/sources.md).
Propriétaire : M2.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

CATALOG_URL = "https://gbfs.citibikenyc.com/gbfs/gbfs.json"
DEFAULT_DATA_DIR = Path(os.environ.get("BIKEFLOW_DATA_DIR",
                                       Path(__file__).resolve().parents[1] / "data"))


def get(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "bikeflow-downloader/1.0"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    p.add_argument("--feed", default="station_information")
    args = p.parse_args(argv)

    catalog = json.loads(get(CATALOG_URL))
    url = next(f["url"] for f in catalog["data"]["en"]["feeds"] if f["name"] == args.feed)
    now = datetime.now(timezone.utc)
    body = get(url)
    payload = json.loads(body)

    out_dir = args.data_dir / "raw" / "gbfs"
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    out = out_dir / f"{args.feed}_{stamp}.json"
    out.write_bytes(body)
    # copie stable pour les scripts qui veulent « le dernier instantané »
    (out_dir / f"{args.feed}_latest.json").write_bytes(body)

    meta = {
        "feed": args.feed, "catalog_url": CATALOG_URL, "url": url,
        "downloaded_at": now.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "last_updated": datetime.fromtimestamp(payload["last_updated"], timezone.utc)
                                .isoformat().replace("+00:00", "Z"),
        "ttl": payload.get("ttl"), "version": payload.get("version"),
        "stations": len(payload["data"]["stations"]),
        "size_bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(),
        "file": out.name,
    }
    (out_dir / f"{args.feed}_{stamp}.manifest.json").write_text(json.dumps(meta, indent=2) + "\n")
    print(f"{meta['stations']} stations → {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
