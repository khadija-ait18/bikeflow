#!/usr/bin/env python3
"""Télécharge un mois de trajets Citi Bike NYC et écrit un manifeste.

Usage (hôte ou conteneur, bibliothèque standard uniquement) :
    python scripts/download_trips.py 202611
    python scripts/download_trips.py 202611 --data-dir data --force

Résultat :
    data/raw/trips/AAAAMM/AAAAMM-citibike-tripdata.zip   archive d'origine
    data/raw/trips/AAAAMM/csv/*.csv                      CSV extraits (à plat)
    data/raw/trips/AAAAMM/manifest.json                  URL, date, taille, sha256, CSV

Seuls les fichiers NYC sont visés (pas les fichiers « JC- » de Jersey City).
Propriétaire : M2.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import shutil
import sys
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

BASE_URL = "https://s3.amazonaws.com/tripdata"
LICENSE = {
    "name": "Citi Bike Data License Agreement",
    "licensor": "Lyft Bikes and Scooters, LLC",
    "url": "https://citibikenyc.com/data-sharing-policy",
}
DEFAULT_DATA_DIR = Path(os.environ.get("BIKEFLOW_DATA_DIR",
                                       Path(__file__).resolve().parents[1] / "data"))
CHUNK = 1 << 20


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(CHUNK), b""):
            h.update(block)
    return h.hexdigest()


def download(url: str, dest: Path) -> None:
    """Téléchargement en flux vers un fichier .part, renommé à la fin."""
    tmp = dest.with_suffix(dest.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": "bikeflow-downloader/1.0"})
    with urllib.request.urlopen(req, timeout=60) as resp, tmp.open("wb") as out:
        total = int(resp.headers.get("Content-Length", 0))
        done = 0
        for block in iter(lambda: resp.read(CHUNK), b""):
            out.write(block)
            done += len(block)
            if total and done % (50 * CHUNK) < CHUNK:
                print(f"  {done / 1e6:,.0f} / {total / 1e6:,.0f} Mo", file=sys.stderr)
    if total and tmp.stat().st_size != total:
        raise IOError(f"taille reçue {tmp.stat().st_size} ≠ Content-Length {total}")
    tmp.replace(dest)


def _safe_name(member: str) -> str | None:
    """Nom de fichier à plat, ou None pour les entrées à ignorer (dossiers, __MACOSX)."""
    if member.endswith("/") or "__MACOSX" in member or Path(member).name.startswith("."):
        return None
    return Path(member).name  # à plat : jamais de chemin relatif (« ../ »)


def extract_csvs(zf: zipfile.ZipFile, out_dir: Path) -> list[Path]:
    """Extrait les CSV, y compris ceux de ZIP imbriqués (archives annuelles)."""
    written: list[Path] = []
    for info in zf.infolist():
        name = _safe_name(info.filename)
        if name is None:
            continue
        if name.lower().endswith(".zip"):
            with zf.open(info) as raw, zipfile.ZipFile(io.BytesIO(raw.read())) as inner:
                written += extract_csvs(inner, out_dir)
        elif name.lower().endswith(".csv"):
            target = out_dir / name
            with zf.open(info) as src, target.open("wb") as dst:
                shutil.copyfileobj(src, dst, CHUNK)
            written.append(target)
    return written


def count_lines(path: Path) -> int:
    n = 0
    with path.open("rb") as f:
        for block in iter(lambda: f.read(CHUNK), b""):
            n += block.count(b"\n")
    return n


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("month", help="mois AAAAMM, ex. 202611")
    p.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    p.add_argument("--force", action="store_true", help="retélécharger même si l'archive existe")
    args = p.parse_args(argv)

    if not re.fullmatch(r"20\d{2}(0[1-9]|1[0-2])", args.month):
        p.error("le mois doit être au format AAAAMM (ex. 202611)")

    file_name = f"{args.month}-citibike-tripdata.zip"
    url = f"{BASE_URL}/{file_name}"
    month_dir = args.data_dir / "raw" / "trips" / args.month
    csv_dir = month_dir / "csv"
    month_dir.mkdir(parents=True, exist_ok=True)
    archive = month_dir / file_name

    if archive.exists() and not args.force:
        print(f"Archive déjà présente : {archive} (--force pour retélécharger)")
        downloaded_at = None
    else:
        print(f"Téléchargement de {url}")
        download(url, archive)
        downloaded_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

    if csv_dir.exists():
        shutil.rmtree(csv_dir)
    csv_dir.mkdir()
    with zipfile.ZipFile(archive) as zf:
        csvs = sorted(extract_csvs(zf, csv_dir))
    if not csvs:
        raise SystemExit(f"aucun CSV trouvé dans {archive}")

    manifest_path = month_dir / "manifest.json"
    if downloaded_at is None and manifest_path.exists():
        downloaded_at = json.loads(manifest_path.read_text()).get("downloaded_at")

    files = []
    for c in csvs:
        lines = count_lines(c)
        files.append({"name": c.name, "size_bytes": c.stat().st_size,
                      "sha256": sha256_of(c), "data_rows": max(lines - 1, 0)})

    manifest = {
        "source": "Citi Bike System Data (NYC)",
        "month": args.month,
        "url": url,
        "downloaded_at": downloaded_at,
        "archive": {"name": file_name, "size_bytes": archive.stat().st_size,
                    "sha256": sha256_of(archive)},
        "csv_count": len(files),
        "csv_total_bytes": sum(f["size_bytes"] for f in files),
        "csv_total_data_rows": sum(f["data_rows"] for f in files),
        "csv_files": files,
        "license": LICENSE,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
    print(f"{len(files)} CSV, {manifest['csv_total_data_rows']:,} lignes → {manifest_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
