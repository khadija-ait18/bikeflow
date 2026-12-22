import csv
import io
import json
from zipfile import ZipFile

from ingestion.qualite_historique import COLONNES, profiler


def test_controles_entre_fichiers(tmp_path):
    archive = tmp_path / "test.zip"
    reference = tmp_path / "stations.json"
    reference.write_text(json.dumps({"data": {"stations": [{"short_name": "01"}]}}))
    with ZipFile(archive, "w") as z:
        for i, code in enumerate(["01", ""]):
            texte = io.StringIO()
            sortie = csv.DictWriter(texte, fieldnames=sorted(COLONNES))
            sortie.writeheader()
            sortie.writerow(dict(ride_id="R", start_station_id=code, end_station_id=code,
                                 started_at="2025-01-01 01:00", ended_at="2025-01-01 02:00"))
            z.writestr(f"{i}.csv", texte.getvalue())
    stats = profiler(archive, reference, taille=1)["controles"]
    assert stats["repetitions_ride_id"] == 1
    assert stats["deux_associes"] == 1
    assert stats["deux_absents"] == stats["au_moins_un_absent"] == 1
