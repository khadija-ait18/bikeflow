"""Transformation CSV Citi Bike → schéma silver.trips (fonctions pures, sans écriture).

Utilisée par le job Silver (lakehouse/silver/build_trips.py), le profilage (J1), le test Delta et
l'échantillon gold.hourly. Règles : contracts/silver.trips/README.md.
Propriétaire : M2.
"""
from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lakehouse.schemas import RAW_TRIPS, SILVER_TRIPS

LOCAL_TZ = "America/New_York"
MAX_DURATION_S = 24 * 3600
RIDEABLE_TYPES = ("classic_bike", "electric_bike", "docked_bike")
MEMBER_CASUAL = ("member", "casual")
# Emprise large (NYC + Jersey City + Hoboken) : au-delà, coordonnée considérée invalide.
LAT_RANGE = (40.4, 41.1)
LNG_RANGE = (-74.4, -73.6)
# Codes de quality_issues(), dans l'ordre du contrat (rapport qualité : 0 affiché si aucun rejet)
QUALITY_RULES = ("TRIP_ID_NULL", "TIME_NULL", "DURATION_NEGATIVE", "DURATION_GT_24H",
                 "RIDEABLE_TYPE_INVALID", "MEMBER_CASUAL_INVALID", "COORD_OUT_OF_RANGE")


def read_raw_csv(spark, path: str) -> DataFrame:
    """Lit les CSV mensuels en texte (aucune inférence de type)."""
    return spark.read.option("header", True).schema(RAW_TRIPS).csv(path)


def normalize_station_id(col: Column) -> Column:
    """Identifiant de station normalisé : texte sans espaces de bord, chaîne vide → null.

    Le reste est conservé tel quel : c'est la valeur du champ GBFS `short_name`
    (ex. « 6131.1 », « 5303.06_ », « JC013 », « HB101 »). Ne jamais le convertir en nombre.
    """
    t = F.trim(col)
    return F.when(t == "", F.lit(None)).otherwise(t)


def local_to_utc(col: Column) -> Column:
    """Heure locale New York sans fuseau (texte CSV) → timestamp UTC.

    Pendant l'heure répétée du passage à l'heure d'hiver (ex. 2026-11-01 01:00–01:59),
    Spark choisit le premier passage (EDT, UTC−4).
    """
    return F.to_utc_timestamp(F.to_timestamp(col), LOCAL_TZ)


def _is_ambiguous_local(local_txt: Column) -> Column:
    """Vrai si l'heure locale existe deux fois (repli DST) : utc+1h retombe sur la même heure locale."""
    utc = local_to_utc(local_txt)
    return F.from_utc_timestamp(utc + F.expr("INTERVAL 1 HOUR"), LOCAL_TZ) == F.to_timestamp(local_txt)


def to_silver(raw: DataFrame, ingest_date, keep: Sequence[str] = ()) -> DataFrame:
    """Typage et normalisation vers silver.trips. Ne filtre rien (voir `quality_issues`).

    Correction DST : si l'arrivée tombe dans l'heure répétée et précède le départ, elle
    appartient au second passage (EST) → +1 h. Un trajet entièrement dans le second passage
    reste décalé d'une heure (indétectable) : limite documentée.
    `keep` : colonnes de `raw` à conserver en plus (ex. ligne brute pour la quarantaine).
    """
    start = local_to_utc(F.col("started_at"))
    end0 = local_to_utc(F.col("ended_at"))
    end = (F.when((end0 < start) & _is_ambiguous_local(F.col("ended_at"))
                  & (end0 + F.expr("INTERVAL 1 HOUR") >= start),
                  end0 + F.expr("INTERVAL 1 HOUR"))
            .otherwise(end0))
    out = raw.select(
        F.trim("ride_id").alias("trip_id"),
        F.trim("rideable_type").alias("rideable_type"),
        start.alias("start_time"),
        end.alias("end_time"),
        normalize_station_id(F.col("start_station_id")).alias("start_station_id"),
        normalize_station_id(F.col("end_station_id")).alias("end_station_id"),
        *[F.col(c).cast("double").alias(c) for c in ("start_lat", "start_lng", "end_lat", "end_lng")],
        F.trim("member_casual").alias("member_casual"),
        *keep,
    )
    out = out.withColumn(
        "duration_s",
        F.round((F.unix_millis("end_time") - F.unix_millis("start_time")) / 1000).cast("long"),
    ).withColumn("ingest_date", F.lit(ingest_date).cast("date")
    ).withColumn("start_date", F.to_date("start_time"))   # date UTC (session Spark en UTC)
    return out.select([f.name for f in SILVER_TRIPS.fields] + list(keep))


def quality_issues(df: DataFrame) -> Column:
    """Tableau des règles violées par ligne (vide = ligne conforme). Codes : voir le contrat.

    Attention à la logique à trois valeurs de Spark : une condition qui vaut null n'est pas
    signalée (`F.when(null, …)` → null, retiré par le filtre). Toute règle portant sur une
    colonne pouvant être nulle doit traiter le null explicitement (`isNull() | …`).
    """
    def not_in_enum(c, allowed):
        # ~isin(...) vaut null (et non true) quand la valeur est nulle
        return F.col(c).isNull() | ~F.col(c).isin(*allowed)

    def coord_bad(lat, lng):
        return ((F.col(lat).isNotNull() & ~F.col(lat).between(*LAT_RANGE))
                | (F.col(lng).isNotNull() & ~F.col(lng).between(*LNG_RANGE)))

    rules = [
        ("TRIP_ID_NULL", F.col("trip_id").isNull()),
        ("TIME_NULL", F.col("start_time").isNull() | F.col("end_time").isNull()),
        ("DURATION_NEGATIVE", F.col("duration_s") < 0),
        ("DURATION_GT_24H", F.col("duration_s") > MAX_DURATION_S),
        ("RIDEABLE_TYPE_INVALID", not_in_enum("rideable_type", RIDEABLE_TYPES)),
        ("MEMBER_CASUAL_INVALID", not_in_enum("member_casual", MEMBER_CASUAL)),
        ("COORD_OUT_OF_RANGE", coord_bad("start_lat", "start_lng") | coord_bad("end_lat", "end_lng")),
    ]
    assert tuple(name for name, _ in rules) == QUALITY_RULES
    return F.filter(F.array(*[F.when(cond, F.lit(name)) for name, cond in rules]),
                    lambda x: x.isNotNull())
