"""Comparer trois publications GBFS par flux en respectant le TTL annoncé."""

import csv
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from explorer_gbfs import CATALOGUE, lire_json


def comparer(avant, apres):
    """Comparer par station, indépendamment de l'ordre des lignes."""
    if avant is None:
        return "", ""
    ecart = apres["last_updated"] - avant["last_updated"]
    anciennes = avant["stations"]
    nouvelles = apres["stations"]
    changements = sum(anciennes.get(i) != nouvelles.get(i)
                      for i in anciennes.keys() | nouvelles.keys())
    return ecart, changements


def main():
    flux = lire_json(CATALOGUE)["data"]["en"]["feeds"]
    urls = {f["name"]: f["url"] for f in flux}
    dossier = Path(__file__).resolve().parents[1] / "data" / "raw"
    dossier.mkdir(parents=True, exist_ok=True)
    debut = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    fichier = dossier / f"frequence_{debut}.csv"
    print(f"Relevés : {fichier}", flush=True)
    precedents = {}
    with fichier.open("x", newline="", encoding="utf-8") as sortie:
        csv_out = csv.writer(sortie)
        csv_out.writerow(["collecte_utc", "flux", "last_updated", "ttl_s",
                          "stations", "ecart_publication_s", "stations_modifiees"])
        for numero in range(1, 4):
            attente = 60
            for nom in ("station_information", "station_status"):
                doc = lire_json(urls[nom])
                heure = datetime.now(timezone.utc).isoformat(timespec="seconds")
                lignes = doc["data"]["stations"]
                stations = {s["station_id"]: s for s in lignes}
                if not stations or len(stations) != len(lignes):
                    raise ValueError(f"{nom} vide ou identifiants dupliqués")
                actuel = {"last_updated": int(doc["last_updated"]), "stations": stations}
                ecart, changements = comparer(precedents.get(nom), actuel)
                precedents[nom] = actuel
                ttl = int(doc["ttl"])
                attente = max(attente, ttl)
                ligne = [heure, nom, actuel["last_updated"], ttl, len(lignes), ecart, changements]
                csv_out.writerow(ligne)
                sortie.flush()
                print(f"{numero}/3", *ligne, flush=True)
            if numero < 3:
                time.sleep(attente)


if __name__ == "__main__":
    try:
        main()
    except (requests.RequestException, ValueError, KeyError, OSError) as erreur:
        raise SystemExit(f"Mesure incomplète : {erreur}")
