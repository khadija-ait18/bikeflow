"""Rejeu local des N premières lignes, triées après séparation des mouvements."""
import argparse
import csv
import json
import sqlite3
from contextlib import closing
from tempfile import TemporaryDirectory
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator

if __package__:
    from .demo_trajet import ROOT, SCHEMA, charger_stations, message, mouvements
else:
    from demo_trajet import ROOT, SCHEMA, charger_stations, message, mouvements


def paires_valides(lignes, stations, bilan):
    for ligne in lignes:
        bilan["lus"] += 1
        try:
            yield mouvements(ligne, stations)
        except ValueError as erreur:
            bilan[str(erreur)] += 1


def tri_memoire(paires, bilan):
    vus, evenements = set(), []
    for paire in paires:
        ride = paire[0][1]
        if ride in vus:
            bilan["doublons"] += 1
            continue
        vus.add(ride)
        evenements.extend(paire)
    yield from sorted(evenements)


def tri_disque(paires, bilan):
    """Même ordre global que sorted, y compris entre deux fichiers CSV."""
    with TemporaryDirectory(prefix="bikeflow-") as dossier, closing(
        sqlite3.connect(Path(dossier) / "rejeu.sqlite")
    ) as db:
        db.execute("PRAGMA temp_store=FILE")
        db.execute("PRAGMA cache_size=-16384")
        db.execute("CREATE TABLE trajets (id TEXT PRIMARY KEY) WITHOUT ROWID")
        db.execute("CREATE TABLE mouvements (utc TEXT, ride TEXT, action TEXT, "
                   "station TEXT, capacite INTEGER, delta INTEGER)")
        for paire in paires:
            ajout = db.execute("INSERT OR IGNORE INTO trajets VALUES (?)", (paire[0][1],))
            if not ajout.rowcount:
                bilan["doublons"] += 1
                continue
            # UTC et précision fixes pour que l'ordre textuel soit chronologique.
            db.executemany("INSERT INTO mouvements VALUES (?,?,?,?,?,?)",
                           [(t.isoformat(timespec="microseconds"), *suite) for t, *suite in paire])
        db.commit()
        for t, *suite in db.execute("SELECT * FROM mouvements ORDER BY utc, ride, action"):
            yield (datetime.fromisoformat(t), *suite)


def flux(lignes, stations, ingestion, bilan, *, disque=True, avec_instant=False):
    stocks, en_route = {}, set()
    tri = tri_disque if disque else tri_memoire
    bilan["trajets terminés"] = bilan["vélos encore en route"] = 0
    for evt in tri(paires_valides(lignes, stations, bilan), bilan):
        _, ride, mouvement, sid, capacite, delta = evt
        stock = stocks.get(sid, capacite // 2)
        if mouvement == "departure":
            if stock == 0:
                bilan["départs impossibles"] += 1
                continue
            en_route.add(ride)
        else:
            if ride not in en_route:
                continue
            en_route.remove(ride)
            if stock == capacite:
                bilan["retours impossibles"] += 1
                bilan["vélos encore en route"] += 1
                continue
            bilan["trajets terminés"] += 1
        stocks[sid] = stock + delta
        msg = message(evt, stocks[sid], ingestion)
        # Garder les microsecondes pour le rythme du rejeu, hors du contrat JSON.
        yield (evt[0], msg) if avec_instant else msg


def rejouer(lignes, stations, ingestion):
    """Interface en mémoire réservée aux petits tests."""
    bilan = Counter()
    return list(flux(lignes, stations, ingestion, bilan, disque=False)), bilan


def lire(dossier):
    fichiers = sorted(dossier.glob("*.csv"))
    if not fichiers:
        raise FileNotFoundError(dossier)
    for fichier in fichiers:
        with fichier.open(encoding="utf-8-sig", newline="") as flux:
            yield from csv.DictReader(flux)


if __name__ == "__main__":
    from itertools import islice

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path, nargs="?", help="JSON J2 facultatif, table M2 par défaut")
    parser.add_argument("--limite", type=int, default=1000)
    args = parser.parse_args()
    if args.limite < 1:
        parser.error("La limite doit être positive")
    lignes = islice(lire(ROOT / "data/raw/trips/202611/csv"), args.limite)
    bilan = Counter()
    resultats = flux(lignes, charger_stations(args.reference), datetime.now(timezone.utc), bilan)
    validator = Draft202012Validator(json.loads(SCHEMA.read_bytes()))
    nombre = 0
    for msg in resultats:
        validator.validate(msg)
        nombre += 1
    for champ, valeur in bilan.items():
        print(champ, ":", valeur)
    print(nombre, "messages conformes au schéma. Aucun envoi Kafka.")
