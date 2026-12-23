"""Écriture / lecture Delta de 10 000 trajets au schéma silver.trips, et MERGE idempotent.

Source : les CSV réels de data/raw/trips/ s'ils ont été téléchargés
(scripts/download_trips.py), sinon 10 000 trajets synthétiques au même format brut.
Table de test : data/tmp/delta_test (recréée à chaque exécution).
"""
import os
import random
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse.schemas import RAW_TRIP_COLUMNS, SILVER_TRIPS  # noqa: E402
from lakehouse.silver.trips_transform import read_raw_csv, to_silver  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("BIKEFLOW_DATA_DIR", ROOT / "data"))
DELTA_PATH = DATA / "tmp" / "delta_test"
N = 10_000


def _synthetic_raw(spark):
    rnd = random.Random(7)
    t0 = datetime(2026, 11, 2, 6, 0, 0)
    rows = []
    for i in range(N):
        s = t0 + timedelta(seconds=rnd.randint(0, 6 * 86400), milliseconds=rnd.randint(0, 999))
        e = s + timedelta(seconds=rnd.randint(60, 3600))
        sid, eid = f"{rnd.randint(3000, 8999)}.{rnd.randint(1, 15):02d}", f"{rnd.randint(3000, 8999)}.0{rnd.randint(1, 9)}"
        rows.append((str(10**18 + i), rnd.choice(["classic_bike", "electric_bike"]),
                     s.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3], e.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                     "Station A", sid, "Station B", eid,
                     "40.75", "-73.98", "40.72", "-73.99", rnd.choice(["member", "casual"])))
    return spark.createDataFrame(rows, RAW_TRIP_COLUMNS)


@pytest.fixture(scope="module")
def trips(spark):
    csvs = sorted((DATA / "raw" / "trips").glob("*/csv/*.csv"))
    raw = read_raw_csv(spark, str(csvs[0])).limit(N) if csvs else _synthetic_raw(spark)
    df = to_silver(raw, date(2026, 12, 21)).localCheckpoint()   # figer les 10 000 lignes
    assert df.count() == N
    return df


@pytest.fixture(scope="module")
def delta_path(trips):
    shutil.rmtree(DELTA_PATH, ignore_errors=True)
    trips.write.format("delta").mode("overwrite").save(str(DELTA_PATH))
    yield str(DELTA_PATH)


def _types(schema):
    return [(f.name, f.dataType.simpleString()) for f in schema.fields]


def test_write_then_read_delta(spark, delta_path):
    back = spark.read.format("delta").load(delta_path)
    assert back.count() == N
    assert _types(back.schema) == _types(SILVER_TRIPS)
    assert back.select("trip_id").distinct().count() == N
    hist = DeltaTable.forPath(spark, delta_path).history().select("operation").collect()
    assert hist[-1]["operation"] == "WRITE"


def _merge(spark, path, updates):
    (DeltaTable.forPath(spark, path).alias("t")
     .merge(updates.alias("s"), "t.trip_id = s.trip_id")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())


def test_merge_is_idempotent(spark, delta_path, trips):
    # deux fois le même lot (moitié déjà présente + 100 nouvelles lignes) → même résultat
    new = trips.limit(100).withColumn("trip_id", F.concat(F.lit("9"), F.col("trip_id")))
    batch = trips.limit(N // 2).unionByName(new).localCheckpoint()
    _merge(spark, delta_path, batch)
    n1 = spark.read.format("delta").load(delta_path).count()
    _merge(spark, delta_path, batch)
    n2 = spark.read.format("delta").load(delta_path).count()
    assert n1 == n2 == N + 100
    ops = [r["operation"] for r in DeltaTable.forPath(spark, delta_path).history().collect()]
    assert ops[:2] == ["MERGE", "MERGE"]


def test_merge_updates_instead_of_duplicating(spark, delta_path, trips):
    one = trips.limit(1).withColumn("member_casual", F.lit("casual")).withColumn("ingest_date", F.lit(date(2026, 12, 22)))
    tid = one.first()["trip_id"]
    before = spark.read.format("delta").load(delta_path).count()
    _merge(spark, delta_path, one)
    t = spark.read.format("delta").load(delta_path)
    assert t.count() == before
    row = t.where(F.col("trip_id") == tid).collect()
    assert len(row) == 1 and str(row[0]["ingest_date"]) == "2026-12-22"
