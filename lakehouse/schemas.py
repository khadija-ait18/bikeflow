"""Schémas Spark des tables du lakehouse, alignés sur contracts/ (propriétaire : M2).

Toute modification ici doit suivre une PR sur le contrat correspondant ;
tests/test_contracts_m2.py vérifie que les noms de colonnes restent identiques au JSON Schema.
"""
from pyspark.sql.types import (ArrayType, DateType, DoubleType, LongType, StringType,
                               StructField, StructType, TimestampType)

# Fichiers CSV Citi Bike (format depuis 2021). Tout est lu en texte : ride_id dépasse parfois
# la plage d'un long (19 chiffres) et les identifiants de station perdraient leurs zéros
# finaux (« 6131.10 » ≠ « 6131.1 ») s'ils étaient lus comme nombres.
RAW_TRIP_COLUMNS = [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name", "end_station_id",
    "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
]
RAW_TRIPS = StructType([StructField(c, StringType(), True) for c in RAW_TRIP_COLUMNS])

# Bronze : CSV en texte + métadonnées d'ingestion (table interne à M2, docs/lakehouse.md)
BRONZE_TRIPS = StructType(RAW_TRIPS.fields + [
    StructField("_source_file", StringType(), True),
    StructField("_ingest_ts", TimestampType(), True),
    StructField("_ingest_month", StringType(), True),
    StructField("_manifest_sha256", StringType(), True),
])

# Quarantaine Silver : ligne Bronze d'origine + règles violées
TRIPS_REJECTED = StructType(BRONZE_TRIPS.fields + [
    StructField("rules", ArrayType(StringType()), True),
    StructField("rejected_date", DateType(), True),
])

# contracts/silver.trips/schema.json
SILVER_TRIPS = StructType([
    StructField("trip_id", StringType(), False),
    StructField("rideable_type", StringType(), False),
    StructField("start_time", TimestampType(), False),
    StructField("end_time", TimestampType(), False),
    StructField("start_station_id", StringType(), True),
    StructField("end_station_id", StringType(), True),
    StructField("start_lat", DoubleType(), True),
    StructField("start_lng", DoubleType(), True),
    StructField("end_lat", DoubleType(), True),
    StructField("end_lng", DoubleType(), True),
    StructField("member_casual", StringType(), False),
    StructField("duration_s", LongType(), False),
    StructField("ingest_date", DateType(), False),
    StructField("start_date", DateType(), False),   # partition : date UTC de start_time
])

# contracts/gold.hourly/schema.json
_LAGS = [f"{k}_lag_{h}h" for k in ("departures", "arrivals") for h in (1, 24, 168)]
GOLD_HOURLY = StructType([
    StructField("station_id", StringType(), False),
    StructField("hour_start", TimestampType(), False),
    StructField("hour_local", StringType(), False),
    StructField("departures", LongType(), False),
    StructField("arrivals", LongType(), False),
    StructField("temperature", DoubleType(), True),
    StructField("precipitation", DoubleType(), True),
    *[StructField(c, LongType(), True) for c in _LAGS],
    StructField("hour_date", DateType(), False),    # partition : date UTC de hour_start
])
