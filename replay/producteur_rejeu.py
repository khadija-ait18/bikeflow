"""Rejouer les trajets Citi Bike localement ou vers Kafka, dans l'ordre historique."""
import argparse
import math
import os
import time
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path

from ingestion.producteur_live import BROKER, TOPIC, VALIDATEUR, publier
from replay.demo_rejeu import flux, lire
from replay.demo_trajet import ROOT, charger_stations

TEST = "bikeflow.m1.replay.test.v1"


def cadencer(evenements, debit=None, vitesse=None, *, horloge=time.monotonic, pause=time.sleep):
    """Échéances absolues pour ne pas cumuler les temps de traitement."""
    origine = None
    for rang, (instant, msg) in enumerate(evenements):
        VALIDATEUR.validate(msg)
        if origine is None:
            origine, debut = instant, horloge()
        if vitesse is not None:
            delai = (instant - origine).total_seconds() / vitesse
        else:
            delai = rang / debit
        attente = debut + delai - horloge()
        if attente > 0:
            pause(attente)
        yield msg


def options(argv):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mois", default="202611", help="AAAAMM")
    p.add_argument("--data-dir", type=Path, default=Path(os.getenv("BIKEFLOW_DATA_DIR", ROOT / "data")))
    p.add_argument("--limite", type=int, default=1000, help="Nombre maximal de lignes CSV avant tri")
    rythme = p.add_mutually_exclusive_group()
    rythme.add_argument("--debit", type=float, help="Messages/s, par défaut 100")
    rythme.add_argument("--vitesse", type=float, help="Facteur d'accélération du temps historique")
    p.add_argument("--publier", action="store_true", help="Activer les envois Kafka")
    p.add_argument("--topic", choices=[TEST, TOPIC], default=TEST)
    args = p.parse_args(argv)
    if len(args.mois) != 6 or not args.mois.isascii() or not args.mois.isdigit() or not 1 <= int(args.mois[4:]) <= 12:
        p.error("Mois attendu au format AAAAMM")
    if args.limite < 1:
        p.error("La limite doit être positive")
    if args.debit is None and args.vitesse is None:
        args.debit = 100
    for valeur in (args.debit, args.vitesse):
        if valeur is not None and (not math.isfinite(valeur) or valeur <= 0):
            p.error("Le rythme doit être positif et fini")
    return args


def main(argv=None):
    args = options(argv)
    dossier = args.data_dir / "raw" / "trips" / args.mois / "csv"
    bilan = Counter()
    lignes = islice(lire(dossier), args.limite)
    with closing(flux(lignes, charger_stations(), datetime.now(timezone.utc),
                      bilan, avec_instant=True)) as evenements:
        if not args.publier:
            nombre = 0
            for _, msg in evenements:
                VALIDATEUR.validate(msg)
                nombre += 1
            print(nombre, "messages conformes, sans attente ni envoi Kafka.")
            if not nombre:
                raise SystemExit("Aucun mouvement exploitable")
        else:
            from kafka import KafkaProducer
            # Le tri SQLite peut être long. Ne démarrer le chronomètre qu'après le tri.
            debut = None

            def messages():
                nonlocal debut
                for msg in cadencer(evenements, args.debit, args.vitesse):
                    if debut is None:
                        debut = time.monotonic()
                        print("Début du rejeu UTC :", msg["event_time"], flush=True)
                    yield msg
                if debut is None:
                    raise SystemExit("Aucun mouvement exploitable")
                print("Fin du rejeu UTC :", msg["event_time"])

            with closing(KafkaProducer(bootstrap_servers=BROKER, acks="all",
                                       enable_idempotence=True, linger_ms=20,
                                       allow_auto_create_topics=False)) as producteur:
                partitions = publier(producteur, messages(), args.topic)
                duree = time.monotonic() - debut
                total = sum(partitions.values())
                print(args.topic, "confirmations par partition :", dict(partitions))
                print(f"{total} messages confirmés en {duree:.2f} s, {total / duree:.1f} messages/s")
    print("Bilan :", dict(bilan))


if __name__ == "__main__":
    main()
