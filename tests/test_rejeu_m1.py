from datetime import datetime, timezone, timedelta
from replay.demo_rejeu import rejouer
from replay.demo_trajet import charger_stations, en_utc
import pytest

DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)


def test_heure_repetee_a_new_york():
    depart = en_utc("2026-11-01 01:55:00")
    assert depart == datetime(2026, 11, 1, 5, 55, tzinfo=timezone.utc)
    fin = en_utc("2026-11-01 01:10:00", depart=depart)
    assert fin - depart == timedelta(minutes=15)


def test_heure_inexistante_au_printemps():
    with pytest.raises(ValueError, match="inexistante"):
        en_utc("2026-03-08 02:15:00")


def test_duree_negative_ordinaire():
    depart = en_utc("2026-11-09 01:55:00")
    assert en_utc("2026-11-09 01:10:00", depart=depart) < depart


STATIONS = {code: {"station_id": code, "capacity": 2} for code in "ABC"}


def trajet(ride, a, b, debut, fin):
    return dict(ride_id=ride, start_station_id=a, end_station_id=b,
                started_at="2026-11-09 " + debut, ended_at="2026-11-09 " + fin)


def test_alias_m2_stock_unique():
    stations = charger_stations()
    fiche = stations["5308.04"]
    assert stations["5308.04_"] == fiche
    assert isinstance(fiche["station_id"], str)
    assert "1234.56" not in stations
    lignes = [trajet("1", "5308.04_", "5308.04", "10:00", "10:10")]
    msgs, bilan = rejouer(lignes, stations, DATE)
    assert bilan["trajets terminés"] == 1
    initial = fiche["capacity"] // 2
    assert [m["bikes_available"] for m in msgs] == [initial - 1, initial]


def test_chevauchement_et_renvoi():
    long = trajet("1", "A", "B", "10:00", "10:30")
    court = trajet("2", "B", "A", "10:05", "10:10")
    msgs, bilan = rejouer([court, long, long], STATIONS, DATE)
    assert bilan["doublons"] == 1
    assert [(m["station_id"], m["bikes_available"]) for m in msgs] == [
        ("A", 0), ("B", 0), ("A", 1), ("B", 1)]
    assert [m["event_time"] for m in msgs] == sorted(m["event_time"] for m in msgs)
    autres, _ = rejouer([long, court], STATIONS, DATE + timedelta(days=1))
    assert [m["event_id"] for m in msgs] == [m["event_id"] for m in autres]


def test_depart_impossible_sans_arrivee_fictive():
    msgs, bilan = rejouer([trajet("1","A","B","10:00","10:30"),
                           trajet("2","A","C","10:05","10:15")], STATIONS, DATE)
    assert bilan["départs impossibles"] == 1
    assert [m["station_id"] for m in msgs] == ["A","B"]


def test_station_pleine():
    msgs, bilan = rejouer([trajet("1","A","B","10:00","10:30"),
                           trajet("2","C","B","10:05","10:15")], STATIONS, DATE)
    assert bilan["retours impossibles"] == bilan["vélos encore en route"] == 1
    assert len(msgs) == 3
    assert msgs[-1]["docks_available"] == 0


def test_tri_disque_identique_au_tri_memoire():
    from collections import Counter
    from replay.demo_rejeu import flux
    a = trajet("A", "A", "C", "10:00:00.400", "10:30")
    b = trajet("B", "B", "C", "10:00:00.100", "10:10")
    c = trajet("C", "A", "B", "10:01", "10:02")
    lignes = [a, b, c, a, trajet("D", "X", "C", "10:00", "10:20")]
    attendus, bilan = rejouer(lignes, STATIONS, DATE)
    compte = Counter()
    assert list(flux(iter(lignes), STATIONS, DATE, compte)) == attendus
    assert compte == bilan
    assert attendus[0]["station_id"] == "B"
    assert compte["doublons"] == compte["retours impossibles"] == 1
    assert compte["départs impossibles"] == compte["Station absente ou ambiguë"] == 1

def test_mesure_mois_minimal(tmp_path, monkeypatch):
    import json
    from replay import mesurer_mois

    monkeypatch.setattr(mesurer_mois, "ROOT", tmp_path)
    dossier = tmp_path / "data/raw/trips/202611"
    csv_dir = dossier / "csv"
    csv_dir.mkdir(parents=True)
    reference = tmp_path / "station_information.json"
    reference.write_text(json.dumps({"data": {"stations": [
        dict(short_name=k, **v) for k, v in STATIONS.items()
    ]}}))
    fichier = dossier / "manifest.json"
    fichier.write_text(json.dumps({"month": "202611", "csv_total_data_rows": 2}))
    colonnes = "ride_id,started_at,ended_at,start_station_id,end_station_id\n"
    for n, (a, b) in enumerate([("A", "B"), ("B", "A")]):
        (csv_dir / f"{n}.csv").write_text(
            colonnes + f"{n},2026-11-09 10:0{n},2026-11-09 10:1{n},{a},{b}\n"
        )
    rapport = mesurer_mois.mesurer(reference)
    assert rapport["messages_valides"] == 4
    assert rapport["bilan"]["trajets terminés"] == 2
    assert rapport["pic_resident_Mio"] > 0
    fichier.write_text(json.dumps({"month": "202611", "csv_total_data_rows": 3}))
    with pytest.raises(ValueError, match="Lot incomplet"):
        mesurer_mois.mesurer(reference)
