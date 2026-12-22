"""Compter les trajets CSV sans extraction et contrôler les clés de station."""
import csv
import json
from collections import Counter
from io import TextIOWrapper
from pathlib import Path
from zipfile import ZipFile

RAW = Path(__file__).resolve().parents[1] / "data/raw"
ZIP = RAW / "citibike/202501-citibike-tripdata.zip"


def analyser(chemin, fiches):
    fichiers = []
    departs, retours = Counter(), Counter()
    erreurs = 0
    with ZipFile(chemin) as archive:
        for entree in archive.infolist():
            nom = Path(entree.filename)
            if nom.suffix.lower() != ".csv" or "__MACOSX" in nom.parts or nom.name.startswith("._"):
                continue
            with archive.open(entree) as brut, TextIOWrapper(brut, encoding="utf-8-sig", newline="") as flux:
                lecteur = csv.reader(flux)
                colonnes = next(lecteur)
                debut = colonnes.index("start_station_id")
                fin = colonnes.index("end_station_id")
                lignes = 0
                for ligne in lecteur:
                    if not ligne:
                        continue
                    if len(ligne) != len(colonnes) or ligne == colonnes:
                        erreurs += 1
                        continue
                    departs[ligne[debut].strip()] += 1
                    retours[ligne[fin].strip()] += 1
                    lignes += 1
                fichiers.append(dict(nom=entree.filename, octets=entree.file_size,
                                     trajets=lignes, colonnes=colonnes))
                print(entree.filename, lignes, flush=True)
    if not fichiers:
        raise ValueError("Aucun CSV de trajets détecté")
    bilan = dict(zip_octets=chemin.stat().st_size, fichiers=fichiers,
                 csv_octets=sum(f["octets"] for f in fichiers), trajets=sum(departs.values()),
                 lignes_rejetees=erreurs, depart_absent=departs[""], retour_absent=retours[""])
    ids = (set(departs) | set(retours)) - {""}
    bilan["stations_distinctes"] = len(ids)
    if fiches:
        bilan["reference"] = fiches.parent.name
        stations = json.loads(fiches.read_bytes())["data"]["stations"]
        for cle in ("station_id", "short_name"):
            valeurs = Counter(str(s[cle]).strip() for s in stations if s.get(cle))
            uniques = {v for v in valeurs if valeurs[v] == 1}
            bilan[cle] = dict(correspondances_uniques=len(ids & uniques),
                              ambigues=len(ids & (set(valeurs) - uniques)),
                              departs_associes=sum(departs[v] for v in uniques if v),
                              retours_associes=sum(retours[v] for v in uniques if v))
    return bilan


if __name__ == "__main__":
    reference = max(RAW.glob("*Z/station_information.json"), default=None)
    resultat = analyser(ZIP, reference)
    ZIP.with_suffix(".bilan.json").write_text(json.dumps(resultat, indent=2), encoding="utf8")
    print({k: v for k, v in resultat.items() if k != "fichiers"})
