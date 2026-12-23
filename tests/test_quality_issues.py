"""Règles qualité de silver.trips (`quality_issues`), en particulier le traitement des nulls.

En Spark, `~col.isin(...)` vaut null (et non true) pour une valeur nulle : sans condition
explicite, un champ obligatoire nul passait inaperçu (revue M3, PR #20).
"""
import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from lakehouse.schemas import RAW_TRIP_COLUMNS, RAW_TRIPS  # noqa: E402
from lakehouse.silver.trips_transform import quality_issues, to_silver  # noqa: E402

VALID = {
    "ride_id": "1234567890123456789",
    "rideable_type": "classic_bike",
    "started_at": "2026-11-03 08:00:00.000",
    "ended_at": "2026-11-03 08:15:00.000",
    "start_station_name": "Station A",
    "start_station_id": "6131.1",
    "end_station_name": "Station B",
    "end_station_id": "5303.06",
    "start_lat": "40.75",
    "start_lng": "-73.99",
    "end_lat": "40.76",
    "end_lng": "-73.98",
    "member_casual": "member",
}


def issues(spark, **overrides):
    """Codes qualité produits pour un trajet brut = VALID modifié par `overrides`."""
    row = {**VALID, **overrides}
    raw = spark.createDataFrame([tuple(row.get(c) for c in RAW_TRIP_COLUMNS)], RAW_TRIPS)
    silver = to_silver(raw, "2026-12-01")
    return silver.select(quality_issues(silver).alias("q")).first()["q"]


def test_valid_trip_has_no_issue(spark):
    assert issues(spark) == []


@pytest.mark.parametrize("field,code", [
    ("rideable_type", "RIDEABLE_TYPE_INVALID"),
    ("member_casual", "MEMBER_CASUAL_INVALID"),
])
@pytest.mark.parametrize("value", [None, "", "   "], ids=["null", "vide", "espaces"])
def test_missing_mandatory_enum_is_flagged(spark, field, code, value):
    assert issues(spark, **{field: value}) == [code]


@pytest.mark.parametrize("field,code", [
    ("rideable_type", "RIDEABLE_TYPE_INVALID"),
    ("member_casual", "MEMBER_CASUAL_INVALID"),
])
def test_unknown_enum_value_is_flagged(spark, field, code):
    assert issues(spark, **{field: "scooter"}) == [code]


def test_null_trip_id_is_flagged(spark):
    assert issues(spark, ride_id=None) == ["TRIP_ID_NULL"]


@pytest.mark.parametrize("field", ["started_at", "ended_at"])
@pytest.mark.parametrize("value", [None, "pas une date"], ids=["null", "illisible"])
def test_null_or_unreadable_time_is_flagged(spark, field, value):
    # duration_s est alors nulle : seule TIME_NULL doit être levée
    assert issues(spark, **{field: value}) == ["TIME_NULL"]


def test_null_coordinates_are_allowed(spark):
    # coordonnées nullables dans le contrat (arrivée hors station, vélo non rendu)
    assert issues(spark, end_station_id=None, end_lat=None, end_lng=None) == []


def test_out_of_range_coordinate_is_flagged(spark):
    assert issues(spark, start_lat="0") == ["COORD_OUT_OF_RANGE"]


def test_every_rule_is_null_safe(spark):
    """Une ligne entièrement nulle ne doit pas passer pour conforme."""
    raw = spark.createDataFrame([tuple(None for _ in RAW_TRIP_COLUMNS)], RAW_TRIPS)
    silver = to_silver(raw, "2026-12-01")
    q = silver.select(quality_issues(silver).alias("q")).first()["q"]
    assert set(q) == {"TRIP_ID_NULL", "TIME_NULL", "RIDEABLE_TYPE_INVALID", "MEMBER_CASUAL_INVALID"}
    assert silver.where(F.size(quality_issues(silver)) == 0).count() == 0
