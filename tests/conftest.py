"""Configuration pytest commune : rend le paquet `lakehouse` importable, SparkSession partagée."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="session")
def spark():
    """Session des jobs (lakehouse.jobs.spark_session, en UTC) avec des réglages de test, créée une fois."""
    pytest.importorskip("pyspark")
    from lakehouse.jobs import spark_session
    s = spark_session("bikeflow-tests", {
        "spark.ui.enabled": "false",
        # petites tables : 50 partitions par défaut pour l'état Delta ralentissent chaque écriture
        "spark.databricks.delta.snapshotPartitions": "2",
        # VACUUM liste les fichiers avec ce parallélisme (10 000 par défaut)
        "spark.sql.sources.parallelPartitionDiscovery.parallelism": "4",
    })
    yield s
    s.stop()
