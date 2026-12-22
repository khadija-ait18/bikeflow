"""Analyser une collecte GBFS locale sans modifier les deux fichiers JSON."""

import argparse
import json
from pathlib import Path

import pandas as pd


RAW = Path(__file__).resolve().parents[1] / "data" / "raw"
FLUX = ("station_information", "station_status")


def lire_table(dossier, nom):
    """Chaque station du tableau JSON devient une ligne du DataFrame."""
    fichier = dossier / f"{nom}.json"
    document = json.loads(fichier.read_bytes())
    table = pd.DataFrame(document["data"]["stations"])
    if table.empty:
        raise ValueError(f"{nom} ne contient aucune station.")

    ids = table["station_id"].astype("string").str.strip()
    table["station_id"] = ids
    manquants = ids.fillna("").eq("").sum()
    doublons = ids.duplicated().sum()
    print(f"{nom} : {len(table)} lignes, {fichier.stat().st_size} octets")
    print(f"  Identifiants manquants : {manquants} | Doublons : {doublons}")
    if manquants or doublons:
        raise ValueError(f"Vérifier les identifiants de {nom} avant la jointure.")
    return table


def analyser(dossier):
    print(f"Collecte : {dossier.name}")
    infos = lire_table(dossier, "station_information")
    etats = lire_table(dossier, "station_status")

    # La jointure externe permet de repérer aussi les stations sans correspondance.
    fusion = infos.merge(etats, on="station_id", how="outer",
                         indicator=True, validate="one_to_one")
    stations = fusion[fusion["_merge"] == "both"]
    print(f"Stations communes : {len(stations)}")
    print("Fiches sans état :", (fusion["_merge"] == "left_only").sum())
    print("États sans fiche :", (fusion["_merge"] == "right_only").sum())
    if stations.empty:
        raise ValueError("Aucune station commune.")

    # Les contrôles de qualité portent sur les stations communes.
    champs = ["capacity", "num_bikes_available", "num_docks_available",
              "is_installed", "is_renting", "is_returning"]
    print("\nValeurs manquantes par champ :")
    print(stations[champs].isna().sum().to_string())
    print("Capacités égales à zéro :", stations["capacity"].eq(0).sum())

    # Compter séparément les ruptures déclarées et celles en service.
    installees = stations["is_installed"].eq(1)
    locations = installees & stations["is_renting"].eq(1)
    retours = installees & stations["is_returning"].eq(1)
    sans_velo = stations["num_bikes_available"].eq(0)
    sans_place = stations["num_docks_available"].eq(0)
    print("\nSans vélo :", sans_velo.sum(), "| Location ouverte :", (sans_velo & locations).sum())
    print("Sans place :", sans_place.sum(), "| Retour ouvert :", (sans_place & retours).sum())

    # Appliquer la règle de capacité du contrat sans modifier les données brutes.
    capacite = pd.to_numeric(stations["capacity"], errors="coerce")
    valide = capacite.gt(0) & capacite.mod(1).eq(0)
    print("\nContrôle de capacité (station.status.v1)")
    print(f"Capacité entière positive : {valide.sum()} / {len(stations)} ({valide.mean():.2%})")
    print("Stations à isoler :", (~valide).sum())
    print("Alertes vide après filtrage :", (valide & sans_velo & locations).sum())
    print("Alertes pleine après filtrage :", (valide & sans_place & retours).sum())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dossier", nargs="?", type=Path, help="Dossier des deux JSON")
    dossier = parser.parse_args().dossier
    if dossier is None:
        # Ignorer les téléchargements interrompus auxquels il manque un fichier.
        dossiers = [d for d in RAW.glob("*Z")
                    if all((d / f"{nom}.json").is_file() for nom in FLUX)]
        if not dossiers:
            raise SystemExit("Aucune collecte complète. Lancez python ingestion/collecter_gbfs.py")
        dossier = max(dossiers)
    try:
        analyser(dossier)
    except (OSError, ValueError, KeyError) as erreur:
        raise SystemExit(f"Analyse impossible : {erreur}")
