"""silver.trips → gold.hourly (fonctions pures, sans écriture). Propriétaire : M2.

Grille dense : une ligne par station et par heure UTC de la période, 0 si aucun trajet, pour
que les décalages (lags) soient de vraies heures calendaires. Règles : contracts/gold.hourly/README.md.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from lakehouse.schemas import GOLD_HOURLY

LOCAL_TZ = "America/New_York"
LAGS_H = (1, 24, 168)


def hour_local_iso(hour_utc: str = "hour_start"):
    """Heure locale New York en texte ISO 8601 avec décalage (« 2026-11-09T13:00:00-05:00 »).

    Le décalage explicite distingue les deux « 01:00 » du passage à l'heure d'hiver.
    """
    local = F.from_utc_timestamp(F.col(hour_utc), LOCAL_TZ)
    offset_min = ((F.unix_seconds(local) - F.unix_seconds(F.col(hour_utc))) / 60).cast("int")
    sign = F.when(offset_min < 0, "-").otherwise("+")
    a = F.abs(offset_min)
    return F.concat(F.date_format(local, "yyyy-MM-dd'T'HH:mm:ss"), sign,
                    F.lpad((a / 60).cast("int").cast("string"), 2, "0"), F.lit(":"),
                    F.lpad((a % 60).cast("string"), 2, "0"))


def build_hourly(trips: DataFrame, stations: DataFrame, start_utc: str, end_utc: str) -> DataFrame:
    """Comptes horaires de départs/arrivées par station sur [start_utc, end_utc[.

    trips    : DataFrame au schéma silver.trips (lignes conformes uniquement).
    stations : DataFrame avec une colonne `station_id` (périmètre des stations).
    Les lags sont calculés sur la grille : null quand l'heure décalée sort de la période.
    Météo : colonnes nulles tant qu'elle n'est pas jointe.
    """
    hours = trips.sparkSession.sql(
        f"SELECT explode(sequence(timestamp'{start_utc}', timestamp'{end_utc}' - INTERVAL 1 HOUR,"
        f" INTERVAL 1 HOUR)) AS hour_start")
    grid = stations.select("station_id").distinct().crossJoin(hours)

    dep = (trips.where(F.col("start_station_id").isNotNull())
           .groupBy(F.col("start_station_id").alias("station_id"),
                    F.date_trunc("hour", "start_time").alias("hour_start"))
           .agg(F.count("*").alias("departures")))
    arr = (trips.where(F.col("end_station_id").isNotNull())
           .groupBy(F.col("end_station_id").alias("station_id"),
                    F.date_trunc("hour", "end_time").alias("hour_start"))
           .agg(F.count("*").alias("arrivals")))

    g = (grid.join(dep, ["station_id", "hour_start"], "left")
             .join(arr, ["station_id", "hour_start"], "left")
             .fillna(0, ["departures", "arrivals"]))
    w = Window.partitionBy("station_id").orderBy("hour_start")
    for k in ("departures", "arrivals"):
        for h in LAGS_H:
            g = g.withColumn(f"{k}_lag_{h}h", F.lag(k, h).over(w))
    g = (g.withColumn("hour_local", hour_local_iso())
          .withColumn("temperature", F.lit(None).cast("double"))
          .withColumn("precipitation", F.lit(None).cast("double"))
          .withColumn("hour_date", F.to_date("hour_start")))
    return g.select([F.col(f.name).cast(f.dataType) for f in GOLD_HOURLY.fields])
