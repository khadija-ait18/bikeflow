"""Mesure de couverture du rejeu M1, sans modifier la table de correspondance M2."""
import argparse
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path


def couverture(dossier, reference):
    flux = json.loads(reference.read_bytes())
    index = defaultdict(list)
    for station in flux["data"]["stations"]:
        code = str(station.get("short_name") or "").strip()
        if code:
            index[code].append(station)

    # Une correspondance exacte doit conduire à une seule fiche GBFS.
    uniques = {k: v[0] for k, v in index.items() if len(v) == 1 and v[0].get("station_id")}
    utilisables = {k for k, s in uniques.items()
                   if type(s.get("capacity")) is int and s["capacity"] > 0}
    manifeste = json.loads((dossier / "manifest.json").read_bytes())
    codes = Counter()
    total = associes = capacites = 0
    for fichier in manifeste["csv_files"]:
        with (dossier / "csv" / fichier["name"]).open(encoding="utf-8-sig", newline="") as f:
            lecteur = csv.reader(f, strict=True)
            champs = next(lecteur)
            i, j = champs.index("start_station_id"), champs.index("end_station_id")
            for ligne in lecteur:
                a, b = ligne[i].strip(), ligne[j].strip()
                codes[a] += 1
                codes[b] += 1
                total += 1
                if a in uniques and b in uniques:
                    associes += 1
                    if a in utilisables and b in utilisables:
                        capacites += 1
    if total != manifeste["csv_total_data_rows"] or not total:
        raise ValueError("Nombre de trajets incohérent ou nul")
    absents = codes.pop("", 0)
    print("Mois :", manifeste["month"], "| GBFS :", reference, "| last_updated :", flux["last_updated"])
    print("Extrémités sans code :", absents)
    print("Codes ambigus :", sum(len(index.get(k, [])) > 1 for k in codes))
    for nom, n, base in [
        ("Codes distincts associés", len(codes.keys() & uniques.keys()), len(codes)),
        ("Extrémités renseignées associées", sum(codes[k] for k in uniques), 2*total - absents),
        ("Trajets avec deux stations associées", associes, total),
        ("Trajets avec deux capacités positives après association", capacites, total),
    ]:
        print(nom, f": {n} / {base}", f"({n/base:.2%})" if base else "(sans données)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dossier", type=Path, help="Dossier du mois contenant manifest.json et csv/")
    parser.add_argument("reference", type=Path, help="Instantané station_information.json")
    args = parser.parse_args()
    couverture(args.dossier, args.reference)
