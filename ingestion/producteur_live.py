"""Producteur GBFS live. Lecture seule par défaut, publication locale avec --publier."""
import argparse
import hashlib
import json
import time
from collections import Counter, deque
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

import requests
from jsonschema import Draft202012Validator, ValidationError
from ingestion.explorer_gbfs import CATALOGUE, lire_json

TOPIC = "station.status.v1"
BROKER = "127.0.0.1:9092"
ROOT = Path(__file__).resolve().parents[1]
VALIDATEUR = Draft202012Validator(json.loads(
    (ROOT / "contracts" / TOPIC / "schema.json").read_bytes()))
CHAMPS = ("source", "station_id", "event_time", "bikes_available", "docks_available",
          "capacity", "is_installed", "is_renting", "is_returning", "bikes_disabled", "docks_disabled")


def utc(date):
    return date.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def convertir(etat, capacite, maintenant):
    if type(capacite) is not int or capacite < 1:
        raise ValueError("capacité invalide")
    instant = etat["last_reported"]
    # Écarter les dates sentinelles des années 1970 et les dates futures.
    if type(instant) is not int or not 946684800 <= instant <= maintenant.timestamp():
        raise ValueError("last_reported invalide")
    msg = dict(source="live", station_id=etat["station_id"], schema_version=1,
               event_time=utc(datetime.fromtimestamp(instant, timezone.utc)),
               ingest_time=utc(maintenant), capacity=capacite)
    for champ in ("is_installed", "is_renting", "is_returning"):
        if type(etat[champ]) not in (bool, int) or etat[champ] not in (0, 1):
            raise ValueError(champ)
        msg[champ] = bool(etat[champ])
    for champ in ("bikes_available", "docks_available", "bikes_disabled", "docks_disabled"):
        valeur = etat["num_" + champ]
        if type(valeur) is not int or valeur < 0:
            raise ValueError(champ)
        msg[champ] = valeur
    cle = json.dumps([msg[c] for c in CHAMPS], ensure_ascii=False, separators=(",", ":"))
    msg["event_id"] = hashlib.sha256(cle.encode("utf-8")).hexdigest()
    VALIDATEUR.validate(msg)
    return msg


def preparer(fiches, etats):
    index, rejets, messages = {}, Counter(), []
    for fiche in fiches:
        sid = fiche.get("station_id")
        if isinstance(sid, str):
            index[sid] = fiche.get("capacity") if sid not in index else None
    for etat in etats:
        sid = etat.get("station_id")
        if not isinstance(sid, str) or not sid.strip() or sid not in index:
            rejets["station non identifiée"] += 1
            continue
        try:
            messages.append(convertir(etat, index[sid], datetime.now(timezone.utc)))
        except (KeyError, ValueError, ValidationError) as erreur:
            rejets[str(erreur)] += 1
    return messages, rejets


def collecter(dossier):
    if dossier:
        def charger(nom):
            return json.loads((dossier / (nom + ".json")).read_bytes())
    else:
        flux = lire_json(CATALOGUE)["data"]["en"]["feeds"]
        urls = {f["name"]: f["url"] for f in flux}
        def charger(nom):
            return lire_json(urls[nom])
    return [charger(n)["data"]["stations"] for n in ("station_information", "station_status")]


def publier(producteur, messages, topic=TOPIC):
    if producteur.partitions_for(topic) != {0, 1, 2}:
        raise RuntimeError("Trois partitions attendues")
    # Le rejeu peut dépasser six millions de messages. Borner les accusés en attente.
    envois, confirmes = deque(), Counter()
    for msg in messages:
        msg["ingest_time"] = utc(datetime.now(timezone.utc))
        cle = msg["station_id"].encode("utf-8")
        valeur = json.dumps(msg, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        envois.append(producteur.send(topic, key=cle, value=valeur))
        if len(envois) >= 512:
            confirmes[envois.popleft().get(timeout=60).partition] += 1
    producteur.flush(timeout=60)
    confirmes.update(f.get(timeout=10).partition for f in envois)
    return confirmes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dossier", type=Path, help="Relevé local pour test sans Kafka")
    mode.add_argument("--publier", action="store_true", help="Envoyer le flux actuel à Kafka")
    parser.add_argument("--cycles", type=int, default=1)
    args = parser.parse_args()
    if args.cycles < 1:
        parser.error("Nombre de cycles positif attendu")
    with ExitStack() as pile:
        if args.publier:
            from kafka import KafkaProducer
            producteur = KafkaProducer(bootstrap_servers=BROKER, acks="all",
                                       enable_idempotence=True, linger_ms=20)
            pile.callback(producteur.close)
        for cycle in range(args.cycles):
            if cycle:
                time.sleep(60)
            for essai in range(3):
                try:
                    fiches, etats = collecter(args.dossier)
                    break
                except requests.RequestException:
                    if essai == 2:
                        raise
                    time.sleep(2 ** essai)
            messages, rejets = preparer(fiches, etats)
            print(len(etats), "états reçus,", len(messages), "valides. Rejets :", dict(rejets))
            if not messages:
                raise SystemExit("Aucun message valide")
            if args.publier:
                print("Envois confirmés par partition :", dict(publier(producteur, messages)))
            else:
                print("Sans publication. Exemple :", json.dumps(messages[0]))


if __name__ == "__main__":
    main()
