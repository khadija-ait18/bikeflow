"""Configuration pytest commune : rend le paquet `lakehouse` importable, SparkSession partagée."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="session")
def spark():
    """SparkSession locale (Delta activé par docker/spark/spark-defaults.conf), créée une fois."""
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.appName("bikeflow-tests")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
