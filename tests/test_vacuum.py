"""VACUUM du lakehouse : rétention par défaut sûre, rétention courte seulement si confirmée."""
import argparse

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from lakehouse.jobs import bronze_trips  # noqa: E402
from lakehouse.vacuum import SAFETY_CHECK, retain_arg, vacuum  # noqa: E402


def test_vacuum_retention(spark, tmp_path):
    path = bronze_trips(tmp_path)
    for start in (0, 100):   # deux versions : la première devient obsolète
        spark.range(start, start + 10).write.format("delta").mode("overwrite").save(path)

    def read(**options):
        # collect() et non count() : count() lit les statistiques du journal, pas les fichiers
        return len(spark.read.format("delta").options(**options).load(path).collect())

    # 168 h : rien d'assez ancien, l'ancienne version reste lisible ; tables absentes ignorées
    bronze, silver, rejected = vacuum(spark, data_dir=tmp_path)
    assert bronze["octets_liberes"] == 0 and read(versionAsOf=0) == 10
    assert silver["statut"] == rejected["statut"] == "absente"

    with pytest.raises(SystemExit, match="FORCE=1"):
        vacuum(spark, 0, data_dir=tmp_path)
    assert read(versionAsOf=0) == 10

    # confirmée : ancienne version purgée, données actuelles intactes, contrôle Delta rétabli
    assert vacuum(spark, 0, force=True, data_dir=tmp_path)[0]["octets_liberes"] > 0
    assert read() == 10
    with pytest.raises(Exception, match="FILE_NOT_EXIST|does not exist|FileNotFound"):
        read(versionAsOf=0)
    assert spark.conf.get(SAFETY_CHECK) == "true"


@pytest.mark.parametrize("bad", ["-1", "7j", "", "1.5"])
def test_retention_argument_is_validated(bad):
    with pytest.raises(argparse.ArgumentTypeError):
        retain_arg(bad)
