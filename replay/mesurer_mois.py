"""Mesure du rejeu complet de novembre 2026. Aucun envoi réseau."""
import argparse
import json
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from replay.demo_rejeu import ROOT, SCHEMA, charger_stations, flux, lire


def pic_memoire():
    import sys
    if sys.platform == "win32":
        import ctypes as c
        from ctypes import wintypes as w

        class Counters(c.Structure):
            _fields_ = [("cb", w.DWORD), ("faults", w.DWORD),
                        ("peak", c.c_size_t), ("rest", c.c_size_t * 7)]

        info = Counters()
        info.cb = c.sizeof(info)
        if not c.windll.psapi.GetProcessMemoryInfo(w.HANDLE(-1), c.byref(info), info.cb):
            raise c.WinError()
        return info.peak
    import resource
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)


def mesurer(reference, rapide=False):
    dossier = ROOT / "data/raw/trips/202611"
    manifeste = json.loads((dossier / "manifest.json").read_bytes())
    schema = json.loads(SCHEMA.read_bytes())
    if rapide:
        from jsonschema_rs import Draft202012Validator
        validateur = Draft202012Validator(schema, validate_formats=True)
    else:
        from jsonschema import Draft202012Validator
        validateur = Draft202012Validator(schema)
    debut = time.perf_counter()
    bilan = Counter()
    def entrees():
        for n, ligne in enumerate(lire(dossier / "csv"), 1):
            if n % 500000 == 0:
                print(n, "lignes lues", flush=True)
            yield ligne

    instant = datetime.now(timezone.utc)
    messages = flux(entrees(), charger_stations(reference), instant, bilan)
    precedent = ""
    nombre = 0
    for nombre, msg in enumerate(messages, 1):
        validateur.validate(msg)
        if msg["event_time"] < precedent or msg["capacity"] != msg["bikes_available"] + msg["docks_available"]:
            raise ValueError("Chronologie ou stock incohérent")
        precedent = msg["event_time"]
        if nombre % 1000000 == 0:
            print(nombre, "messages validés", flush=True)
    duree = time.perf_counter() - debut
    if bilan["lus"] != manifeste["csv_total_data_rows"] or not nombre:
        raise ValueError("Lot incomplet ou vide")
    if nombre != 2 * bilan["trajets terminés"] + bilan["vélos encore en route"]:
        raise ValueError("Bilan incohérent")
    return dict(mois=manifeste["month"], reference=reference.parent.name if reference else "reference/station_mapping.csv",
                debut_utc=instant.isoformat(), bilan=dict(bilan), messages_valides=nombre,
                validateur=type(validateur).__module__, secondes=round(duree, 2),
                messages_par_seconde=round(nombre / duree, 1),
                pic_resident_Mio=round(pic_memoire() / 2**20, 2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path, nargs="?", help="JSON J2 facultatif, table M2 par défaut")
    parser.add_argument("--rapide", action="store_true", help="Utiliser jsonschema-rs")
    args = parser.parse_args()
    print(json.dumps(mesurer(args.reference, args.rapide), ensure_ascii=False, indent=2))
