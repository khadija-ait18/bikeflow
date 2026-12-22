import json
from zipfile import ZipFile

from ingestion.analyser_historique import analyser


def test_mois_multifichier(tmp_path):
    chemin = tmp_path / "mois.zip"
    entete = "start_station_id,end_station_id,station_name\n"
    with ZipFile(chemin, "w") as archive:
        archive.writestr("a.csv", entete + '001.0,002,"A, B"\n')
        archive.writestr("dossier/b.csv", entete + '002,,"C\nD"\n')
        archive.writestr("__MACOSX/._a.csv", "metadonnees")
    fiches = tmp_path / "station_information.json"
    stations = [{"short_name": valeur, "station_id": str(i)}
                for i, valeur in enumerate(["001.0", "002", "002"])]
    fiches.write_text(json.dumps({"data": {"stations": stations}}))
    resultat = analyser(chemin, fiches)
    assert resultat["trajets"] == 2
    assert resultat["stations_distinctes"] == 2
    assert resultat["retour_absent"] == 1
    assert resultat["short_name"]["ambigues"] == 1
    assert resultat["short_name"]["departs_associes"] == 1
    assert resultat["station_id"]["correspondances_uniques"] == 0
