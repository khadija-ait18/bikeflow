"""Démonstration locale sur un seul trajet, sans producteur Kafka."""
import csv
import hashlib
import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[1]
NY = ZoneInfo("America/New_York")
SCHEMA = ROOT / "contracts/station.status.v1/schema.json"


def en_utc(valeur, *, depart=None):
    """Comme Silver, préférer le premier passage de l'heure répétée à New York."""
    try:
        heure = datetime.fromisoformat(valeur)
    except (TypeError, ValueError) as exc:
        raise ValueError("Horodatage invalide") from exc
    if heure.tzinfo is not None:
        raise ValueError("Heure locale sans décalage attendue")
    instant = heure.replace(tzinfo=NY, fold=0).astimezone(timezone.utc)
    if instant.astimezone(NY).replace(tzinfo=None) != heure:
        raise ValueError("Heure locale inexistante")
    if depart is not None and instant < depart:
        second = heure.replace(tzinfo=NY, fold=1).astimezone(timezone.utc)
        if second >= depart:
            return second
    return instant


def horodatage(instant):
    return instant.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def mouvements(trajet, stations):
    """Vérifier les deux stations avant de retenir le trajet."""
    ride = trajet["ride_id"].strip()
    debut = en_utc(trajet["started_at"])
    fin = en_utc(trajet["ended_at"], depart=debut)
    if not ride or not timedelta(0) < fin - debut <= timedelta(days=1):
        raise ValueError("Identifiant ou durée invalide")
    paire = []
    for cote, instant, mouvement, delta in [
        ("start", debut, "departure", -1), ("end", fin, "arrival", 1)
    ]:
        code = trajet[cote + "_station_id"].strip()
        if not code or code not in stations:
            raise ValueError("Station absente ou ambiguë")
        station = stations[code]
        sid = str(station["station_id"])
        capacite = station.get("capacity")
        if type(capacite) is not int or capacite <= 0:
            raise ValueError("Capacité invalide")
        paire.append((instant, ride, mouvement, sid, capacite, delta))
    return paire


def message(evt, stock, ingestion):
    instant, ride, mouvement, sid, capacite, _ = evt
    heure = horodatage(instant)
    cle = json.dumps(["replay", sid, heure, ride, mouvement],
                     ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return {
        "event_id": hashlib.sha256(cle).hexdigest(),
        "station_id": sid, "event_time": heure, "ingest_time": horodatage(ingestion),
        "bikes_available": stock, "docks_available": capacite - stock,
        "capacity": capacite, "source": "replay", "schema_version": 1,
        "is_installed": True, "is_renting": True, "is_returning": True,
        "bikes_disabled": 0, "docks_disabled": 0,
    }


def simuler(trajet, stations, ingestion):
    stocks = {}
    messages = []
    for evt in mouvements(trajet, stations):
        _, _, _, sid, capacite, delta = evt
        stock = stocks.get(sid, capacite // 2) + delta
        if not 0 <= stock <= capacite:
            raise ValueError("Stock simulé impossible")
        stocks[sid] = stock
        messages.append(message(evt, stock, ingestion))
    return messages


def charger_stations(reference=None):
    """Table commune M2 par défaut, instantané JSON explicite pour reproduire J2."""
    if reference is None:
        if not __package__ and str(ROOT) not in sys.path:
            sys.path.insert(0, str(ROOT))
        from lakehouse.stations import read_station_mapping

        table = read_station_mapping()
        if not table["trip_station_id"].is_unique:
            raise ValueError("Code historique dupliqué dans la table M2")
        associees = table.dropna(subset=["trip_station_id", "gbfs_station_id"])
        if associees.groupby("gbfs_station_id").gbfs_capacity.nunique(dropna=False).gt(1).any():
            raise ValueError("Capacités contradictoires pour une station GBFS")
        return {
            ligne.trip_station_id: {
                "station_id": ligne.gbfs_station_id,
                "capacity": int(ligne.gbfs_capacity),
            }
            for ligne in associees.dropna(subset=["gbfs_capacity"]).itertuples()
        }
    stations = {}
    for fiche in json.loads(reference.read_bytes())["data"]["stations"]:
        code = str(fiche.get("short_name") or "").strip()
        stations[code] = fiche if code not in stations else None
    stations = {k: v for k, v in stations.items() if v and v.get("station_id")}
    return stations


def demo(reference):
    stations = charger_stations(reference)
    validator = Draft202012Validator(json.loads(SCHEMA.read_bytes()))
    dossier = ROOT / "data/raw/trips/202611/csv"
    for fichier in sorted(dossier.glob("*.csv")):
        with fichier.open(encoding="utf-8-sig", newline="") as flux:
            for ligne in csv.DictReader(flux):
                try:
                    messages = simuler(ligne, stations, datetime.now(timezone.utc))
                except ValueError:
                    continue
                for msg in messages:
                    validator.validate(msg)
                for cote, msg in zip(("start", "end"), messages):
                    print(cote, ligne[cote + "_station_name"], msg["event_time"],
                          msg["capacity"] // 2, "->", msg["bikes_available"], "vélos")
                    print(json.dumps(msg, ensure_ascii=False))
                print("2 messages conformes au schéma. Aucun envoi Kafka.")
                return
    raise SystemExit("Aucun trajet exploitable dans " + str(dossier))


if __name__ == "__main__":
    if len(sys.argv) > 2:
        raise SystemExit("Usage : python replay/demo_trajet.py [station_information.json]")
    demo(Path(sys.argv[1]) if len(sys.argv) == 2 else None)
