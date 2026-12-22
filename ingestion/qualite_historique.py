"""Profiler les trajets par lots sans modifier les CSV."""
import json
from collections import Counter
from pathlib import Path
from zipfile import ZipFile

import pandas as pd

RAW = Path(__file__).resolve().parents[1] / "data/raw"
ZIP = RAW / "citibike/202501-citibike-tripdata.zip"
COLONNES = set(("ride_id rideable_type started_at ended_at start_station_name "
                "start_station_id end_station_name end_station_id start_lat "
                "start_lng end_lat end_lng member_casual").split())


def profiler(archive, reference, taille=100_000):
    stations = json.loads(reference.read_bytes())["data"]["stations"]
    codes = Counter(str(s["short_name"]).strip() for s in stations if s.get("short_name"))
    uniques = {c for c, n in codes.items() if n == 1 and c}
    vus = set()
    manquants, stats = Counter(), Counter()
    categories = {"rideable_type": Counter(), "member_casual": Counter()}
    with ZipFile(archive) as z:
        for nom in z.namelist():
            p = Path(nom)
            if p.suffix.lower() != ".csv" or "__MACOSX" in p.parts or p.name.startswith("._"):
                continue
            with z.open(nom) as fichier:
                for df in pd.read_csv(fichier, dtype=str, keep_default_na=False, chunksize=taille):
                    if set(df.columns) != COLONNES:
                        raise ValueError(f"Schéma inattendu dans {nom}")
                    stats["lignes"] += len(df)
                    for col in df:
                        manquants[col] += int(df[col].str.strip().eq("").sum())
                    for col in categories:
                        categories[col].update(df[col])
                    # Un ensemble commun aux trois fichiers détecte aussi les répétitions entre lots.
                    for identifiant in df.ride_id:
                        if identifiant.strip():
                            vus.add(identifiant.strip())
                    a = df.start_station_id.str.strip()
                    b = df.end_station_id.str.strip()
                    stats["deux_absents"] += int((a.eq("") & b.eq("")).sum())
                    stats["au_moins_un_absent"] += int((a.eq("") | b.eq("")).sum())
                    stats["deux_associes"] += int((a.isin(uniques) & b.isin(uniques)).sum())
                    debut = pd.to_datetime(df.started_at, format="ISO8601", errors="coerce")
                    fin = pd.to_datetime(df.ended_at, format="ISO8601", errors="coerce")
                    stats["dates_invalides"] += int((debut.isna() | fin.isna()).sum())
                    stats["duree_nulle"] += int((fin == debut).sum())
                    stats["duree_negative"] += int((fin < debut).sum())
                    for col in ("start_lat", "end_lat", "start_lng", "end_lng"):
                        limite = 90 if col.endswith("lat") else 180
                        valeurs = pd.to_numeric(df[col], errors="coerce")
                        stats["coordonnees_invalides_non_vides"] += int(
                            (df[col].str.strip().ne("") & ~valeurs.between(-limite, limite)).sum())
    if not stats["lignes"]:
        raise ValueError("Aucun trajet dans l'archive")
    stats["ride_id_distincts"] = len(vus)
    stats["repetitions_ride_id"] = stats["lignes"] - manquants["ride_id"] - len(vus)
    return dict(reference=reference.parent.name, controles=stats, manquants=manquants,
                categories=categories)


if __name__ == "__main__":
    reference = max(RAW.glob("*Z/station_information.json"), default=None)
    if not reference:
        raise SystemExit("Exécuter collecter_gbfs.py avant ce contrôle.")
    rapport = json.dumps(profiler(ZIP, reference), indent=2, ensure_ascii=False)
    ZIP.with_suffix(".qualite.json").write_text(rapport, encoding="utf-8")
    print(rapport)
