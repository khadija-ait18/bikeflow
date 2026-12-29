import json
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.producteur_live import ROOT, TOPIC, convertir, preparer

NOW = datetime(2026, 12, 21, 9, tzinfo=timezone.utc)
ETAT = dict(station_id="TEST-A", last_reported=int(NOW.timestamp()),
            num_bikes_available=8, num_docks_available=12, num_bikes_disabled=0,
            num_docks_disabled=0, is_installed=1, is_renting=1, is_returning=1)


def test_exemple_et_renvoi():
    exemple = json.loads((ROOT / "contracts" / TOPIC / "valid.json").read_bytes())
    assert convertir(ETAT, 20, NOW) == exemple
    renvoi = convertir(ETAT, 20, NOW + timedelta(minutes=1))
    assert renvoi["event_id"] == exemple["event_id"]
    assert renvoi["ingest_time"] != exemple["ingest_time"]
    autre = dict(ETAT, num_bikes_available=7, num_docks_available=13)
    assert convertir(autre, 20, NOW)["event_id"] != exemple["event_id"]


@pytest.mark.parametrize("champ,valeur", [
    ("last_reported", 86400), ("last_reported", int(NOW.timestamp()) + 60),
    ("num_bikes_available", -1), ("num_docks_disabled", None),
    ("is_renting", "0"), ("is_installed", 2)])
def test_invalide(champ, valeur):
    with pytest.raises(ValueError):
        convertir(dict(ETAT, **{champ: valeur}), 20, NOW)


def test_fermeture_et_rejets():
    fiches = [dict(station_id="TEST-A", capacity=20), dict(station_id="B", capacity=0)]
    msgs, rejets = preparer(fiches, [dict(ETAT, is_renting=0), dict(ETAT, station_id="B"),
                                    dict(ETAT, station_id="C"), {"station_id": "TEST-A"}])
    assert len(msgs) == 1 and msgs[0]["is_renting"] is False
    assert sum(rejets.values()) == 3
