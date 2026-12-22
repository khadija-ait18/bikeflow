"""Afficher cinq stations Citi Bike à partir des flux publics GBFS 1.1."""

from datetime import datetime, timezone

import requests


CATALOGUE = "https://gbfs.citibikenyc.com/gbfs/gbfs.json"


def lire_json(url):
    """Télécharger un document JSON et signaler les erreurs HTTP."""
    reponse = requests.get(url, timeout=30)
    reponse.raise_for_status()
    return reponse.json()


def main():
    # 1. Retrouver les URL publiées par Citi Bike.
    catalogue = lire_json(CATALOGUE)
    flux = catalogue["data"]["en"]["feeds"]
    urls = {element["name"]: element["url"] for element in flux}

    # 2. Lire une fois chaque flux pour tout le réseau.
    infos = lire_json(urls["station_information"])["data"]["stations"]
    etats = lire_json(urls["station_status"])["data"]["stations"]
    print(f"Fiches de stations : {len(infos)} | États reçus : {len(etats)}")

    # 3. Associer chaque état à sa fiche grâce à l'identifiant commun.
    fiches = {fiche["station_id"]: fiche for fiche in infos}
    correspondances = [etat for etat in etats if etat["station_id"] in fiches]
    print(f"États avec fiche : {len(correspondances)}")
    if not correspondances:
        raise SystemExit("Aucune station commune aux deux flux.")

    # 4. Afficher cinq exemples et l'heure de la dernière observation.
    for etat in correspondances[:5]:
        fiche = fiches[etat["station_id"]]
        date = etat.get("last_reported")
        heure = datetime.fromtimestamp(date, timezone.utc).isoformat() if date else "inconnue"
        print(f"\n{fiche['name']} ({etat['station_id']})")
        print(f"  Vélos disponibles : {etat['num_bikes_available']}")
        print(f"  Places libres     : {etat['num_docks_available']}")
        print(f"  Capacité          : {fiche.get('capacity', 'inconnue')}")
        print(f"  Observation UTC   : {heure}")


if __name__ == "__main__":
    try:
        main()
    except requests.RequestException as erreur:
        raise SystemExit(f"Échec de la requête GBFS : {erreur}")
    except KeyError as erreur:
        raise SystemExit(f"Champ GBFS manquant : {erreur}")
