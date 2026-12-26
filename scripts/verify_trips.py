"""Contrôle local, sans téléchargement. Exemple : python scripts/verify_trips.py 202611"""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
from zipfile import ZipFile


def check(condition, message):
    if not condition:
        raise ValueError(message)


def verify(folder):
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    check(manifest["month"] == folder.name, "Mois incohérent")
    archive = manifest["archive"]
    path = folder / f"{folder.name}-citibike-tripdata.zip"
    check(archive["name"] == path.name, "Nom du ZIP incorrect")
    check(path.stat().st_size == archive["size_bytes"], "Taille du ZIP incorrecte")
    with path.open("rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    check(sha == archive["sha256"], "SHA-256 du ZIP incorrect")
    print("ZIP : taille et SHA-256 conformes")

    files = manifest["csv_files"]
    names = {item["name"] for item in files}
    check(0 < len(names) == len(files) == manifest["csv_count"], "Nombre de CSV incorrect")
    check(names == {p.name for p in (folder / "csv").glob("*.csv")}, "Liste des CSV incorrecte")
    total_bytes = total_rows = 0
    header = None
    with ZipFile(path) as zipped:
        members = [m for m in zipped.infolist() if m.filename.lower().endswith(".csv")
                   and "__MACOSX" not in m.filename and not Path(m.filename).name.startswith(".")]
        entries = {Path(m.filename).name: m for m in members}
        check(len(members) == len(names) and names == entries.keys(), "CSV du ZIP incohérents")
        for item in files:
            name = item["name"]
            local = folder / "csv" / name
            size = local.stat().st_size
            check(size == item["size_bytes"], f"{name} : taille incorrecte")
            with zipped.open(entries[name]) as original, local.open("rb") as extracted:
                for stream in (original, extracted):
                    sha = hashlib.file_digest(stream, "sha256").hexdigest()
                    check(sha == item["sha256"], f"{name} : SHA-256 incorrect")
            with local.open(encoding="utf-8-sig", newline="") as stream:
                reader = csv.reader(stream, strict=True)
                columns = next(reader, [])
                if header is None:
                    header = columns
                check(columns == header and len(columns) == 13, f"{name} : en-tête inattendu")
                rows = 0
                for rows, row in enumerate(reader, 1):
                    if len(row) != len(header):
                        raise ValueError(f"{name} : enregistrement {rows} incomplet ou trop long")
            check(rows == item["data_rows"], f"{name} : nombre de trajets incorrect")
            total_rows += rows
            total_bytes += size
            print(f"{name} : {rows} trajets, OK")
    check(total_rows == manifest["csv_total_data_rows"], "Total de trajets incorrect")
    check(total_bytes == manifest["csv_total_bytes"], "Taille totale incorrecte")
    print(f"Manifeste conforme : {len(files)} CSV, {total_rows} trajets, {total_bytes} octets")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("month", help="Mois au format AAAAMM")
    parser.add_argument("--data-dir", type=Path, default=Path(os.environ.get(
        "BIKEFLOW_DATA_DIR", Path(__file__).resolve().parents[1] / "data")))
    args = parser.parse_args()
    if len(args.month) != 6 or not args.month.isdecimal() or not 1 <= int(args.month[4:]) <= 12:
        parser.error("Mois attendu au format AAAAMM")
    verify(args.data_dir / "raw" / "trips" / args.month)
