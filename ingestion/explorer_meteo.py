"""Tester les prévisions et les archives horaires Open-Meteo pour New York."""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests


PARAMETRES = {
    "latitude": 40.7128, "longitude": -74.0060,
    "hourly": "temperature_2m,precipitation", "timezone": "UTC",
}
SOURCES = {
    "prevision": ("https://api.open-meteo.com/v1/forecast", {"forecast_days": 2}),
    "historique": ("https://archive-api.open-meteo.com/v1/archive",
                   {"start_date": "2025-01-01", "end_date": "2025-01-31"}),
}


def verifier(doc, attendu):
    """Vérifier les unités, la continuité et la complétude des séries."""
    unites = doc["hourly_units"]
    if (doc["utc_offset_seconds"], unites["temperature_2m"], unites["precipitation"]) != (0, "°C", "mm"):
        raise ValueError("Fuseau ou unités inattendus")
    table = pd.DataFrame(doc["hourly"])[["time", "temperature_2m", "precipitation"]]
    heures = pd.to_datetime(table.pop("time"), utc=True)
    if not pd.DatetimeIndex(heures).equals(attendu):
        raise ValueError("Période incomplète, heure dupliquée ou ordre incorrect")
    valeurs = table.apply(pd.to_numeric, errors="coerce")
    if valeurs.isna().any().any() or (valeurs["precipitation"] < 0).any():
        raise ValueError("Mesure manquante, non numérique ou précipitation négative")
    return len(heures)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mois-local", action="store_true",
                        help="Inclure les dernières heures de janvier à New York")
    args = parser.parse_args()
    debut = datetime.now(timezone.utc)
    dossier = Path(__file__).resolve().parents[1] / "data" / "raw" / "meteo" / debut.strftime("%Y%m%dT%H%M%S_%fZ")
    dossier.mkdir(parents=True)
    print("Dossier :", dossier)
    bilan = {}
    for nom, (url, options) in SOURCES.items():
        try:
            if nom == "historique" and args.mois_local:
                options = {**options, "end_date": "2025-02-01"}
            instant = datetime.now(timezone.utc)
            reponse = requests.get(url, params={**PARAMETRES, **options}, timeout=40)
            reponse.raise_for_status()
            (dossier / f"{nom}.json").write_bytes(reponse.content)
            if nom == "historique":
                heures = pd.date_range(options["start_date"], options["end_date"] + " 23:00", freq="h", tz="UTC")
            else:
                heures = pd.date_range(instant.date(), periods=24 * options["forecast_days"], freq="h", tz="UTC")
            taille = verifier(reponse.json(), heures)
            if nom == "historique" and args.mois_local:
                # Conserver le JSON brut et fournir les seules heures du mois local en UTC.
                mois = pd.date_range("2025-01-01", "2025-02-01", inclusive="left",
                                     freq="h", tz="America/New_York").tz_convert("UTC")
                meteo = pd.DataFrame(reponse.json()["hourly"]).drop(columns="time")
                meteo.index = heures
                meteo.loc[mois].to_csv(dossier / "janvier_new_york.csv", index_label="time_utc")
                print(f"Mois local : {len(mois)} heures, de {mois[0]} à {mois[-1]}")
            bilan[nom] = dict(url=reponse.url, collecte_utc=instant.isoformat(),
                              octets=len(reponse.content), heures=taille,
                              premiere=str(heures[0]), derniere=str(heures[-1]))
            print(f"{nom} : {taille} heures, {len(reponse.content)} octets, contrôles OK")
        except (requests.RequestException, KeyError, ValueError, TypeError) as erreur:
            bilan[nom] = {"erreur": str(erreur)}
            print(nom, erreur)
    (dossier / "bilan.json").write_text(json.dumps(bilan, indent=2, ensure_ascii=False), encoding="utf-8")
    if any("erreur" in ligne for ligne in bilan.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
