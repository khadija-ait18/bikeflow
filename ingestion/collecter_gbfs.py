"""Archiver les deux flux Citi Bike et mesurer la disponibilité au moment du test."""

from datetime import datetime, timezone
from pathlib import Path

import requests

from explorer_gbfs import CATALOGUE, lire_json


def main():
    flux = lire_json(CATALOGUE)["data"]["en"]["feeds"]
    urls = {f["name"]: f["url"] for f in flux}
    racine = Path(__file__).resolve().parents[1]
    date = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    dossier = racine / "data" / "raw" / date
    dossier.mkdir(parents=True)

    # Conserver les réponses complètes, avant toute transformation.
    lignes = []
    stations = {}
    for nom in ("station_information", "station_status"):
        reponse = requests.get(urls[nom], timeout=30)
        reponse.raise_for_status()
        document = reponse.json()
        (dossier / f"{nom}.json").write_bytes(reponse.content)
        stations[nom] = document["data"]["stations"]
        lignes.append(f"{nom} : {len(stations[nom])} lignes, {len(reponse.content)} octets")
        lignes.append(f"Source : {reponse.url}")
        lignes.append(f"Collecte UTC : {datetime.now(timezone.utc).isoformat()}")

    # Comparer les identifiants dans les deux sens.
    infos = stations["station_information"]
    etats = stations["station_status"]
    fiches = {s["station_id"]: s for s in infos}
    ids = {s["station_id"] for s in etats}
    lignes.extend([
        f"Doublons de fiches : {len(infos) - len(fiches)}",
        f"Doublons d'états : {len(etats) - len(ids)}",
        f"Identifiants communs : {len(ids & fiches.keys())}",
        f"Identifiants sans fiche : {len(ids - fiches.keys())}",
        f"Identifiants sans état : {len(fiches.keys() - ids)}",
    ])

    # Distinguer le stock déclaré de l'autorisation de louer ou de rendre.
    vides = [s for s in etats if s["num_bikes_available"] == 0]
    pleines = [s for s in etats if s["num_docks_available"] == 0]
    lignes.extend([
        f"États avec zéro vélo : {len(vides)}",
        f"  dont station installée et location ouverte : {sum(s['is_installed'] == 1 and s['is_renting'] == 1 for s in vides)}",
        f"États avec zéro place : {len(pleines)}",
        f"  dont station installée et retour ouvert : {sum(s['is_installed'] == 1 and s['is_returning'] == 1 for s in pleines)}",
    ])
    bilan = "\n".join(lignes)
    (dossier / "bilan.txt").write_text(bilan + "\n", encoding="utf-8")
    print(bilan)
    print("Dossier :", dossier)


if __name__ == "__main__":
    try:
        main()
    except (requests.RequestException, KeyError, OSError) as erreur:
        raise SystemExit(f"Collecte incomplète : {erreur}")
