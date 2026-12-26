"""Bronze → silver.trips et quarantaine, pour un mois. Propriétaire : M2.

    make silver MONTH=202611
    python -m lakehouse.silver.build_trips --month 202611       (dans le conteneur Spark)

- lignes conformes : MERGE sur `trip_id` dans silver/trips, partitionnée par `start_date` ;
- lignes rejetées : silver/trips_rejected (ligne brute + `rules`), partition du mois remplacée ;
- rapport : lakehouse/_reports/silver_trips_<mois>_<horodatage>.json.

Le MERGE supprime aussi les trajets du mois absents du lot (retirés d'une archive republiée, ou
devenus non conformes). Le mois est celui de New York, converti en UTC, pas le mois UTC.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from lakehouse.jobs import (DATA_DIR, bronze_trips, last_metrics, month_arg, month_bounds_local,
                            month_bounds_utc, reports_dir, silver_rejected, silver_trips,
                            spark_session)
from lakehouse.schemas import RAW_TRIP_COLUMNS, SILVER_TRIPS, TRIPS_REJECTED
from lakehouse.silver.trips_transform import QUALITY_RULES, quality_issues, to_silver

MAX_REJECT_RATE = 0.01   # contrat silver.trips : au-delà, le chargement échoue


def _checked(bronze: DataFrame, ingest_date) -> DataFrame:
    """Colonnes Silver + colonnes Bronze d'origine (`_raw`) + règles violées (`rules`)."""
    df = to_silver(bronze.withColumn("_raw", F.struct("*")), ingest_date, keep=["_raw"])
    return df.withColumn("rules", quality_issues(df))


def _summarize(checked: DataFrame) -> dict:
    """Comptes du lot en un seul passage, avant toute écriture."""
    ok = F.size("rules") == 0
    row = checked.agg(
        F.count("*").alias("lues"),
        F.count_if(ok).alias("conformes"),
        F.count_distinct(F.when(ok, F.col("trip_id"))).alias("distinctes"),
        *[F.count_if(F.array_contains("rules", r)).alias(r) for r in QUALITY_RULES],
        F.count_if(ok & F.col("start_station_id").isNull()).alias("sans_depart"),
        F.count_if(ok & F.col("end_station_id").isNull()).alias("sans_arrivee"),
        F.count_if(ok & (F.col("duration_s") < 60)).alias("courtes"),
    ).first()
    return {
        "lignes_lues": row["lues"],
        "lignes_conformes": row["conformes"],
        "lignes_rejetees": row["lues"] - row["conformes"],
        "doublons_ecartes": row["conformes"] - row["distinctes"],
        "rejets_par_regle": {r: row[r] for r in QUALITY_RULES},
        "conservees_signalees": {
            "station_depart_nulle": row["sans_depart"],
            "station_arrivee_nulle": row["sans_arrivee"],
            "duree_inferieure_60s": row["courtes"],
        },
    }


def _merge_source(bronze: DataFrame, checked: DataFrame, month: str, ingest_date) -> DataFrame:
    """Lot du MERGE : une ligne par `trip_id`.

    Y sont ajoutés les trajets partis pendant ce mois mais livrés dans le fichier d'un AUTRE
    mois : sans eux, la suppression bornée au mois les effacerait à tort.
    """
    lo, hi = (d.strftime("%Y-%m-%d") for d in month_bounds_local(month))
    others = bronze.where((F.col("_ingest_month") != month)
                          & (F.col("started_at") >= lo) & (F.col("started_at") < hi))
    rows = checked.unionByName(_checked(others, ingest_date)).where(F.size("rules") == 0)
    # Doublon : priorité au fichier du mois, puis ordre stable pour un résultat reproductible.
    w = Window.partitionBy("trip_id").orderBy(
        (F.col("_raw._ingest_month") == month).desc(), "_raw._source_file",
        F.xxhash64(*[f"_raw.{c}" for c in RAW_TRIP_COLUMNS]))
    return (rows.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select(SILVER_TRIPS.names))


def _write_rejected(checked: DataFrame, month: str, path: str) -> None:
    (checked.where(F.size("rules") > 0)
     .select("_raw.*", "rules", F.col("ingest_date").alias("rejected_date"))
     .select(TRIPS_REJECTED.names)
     .coalesce(1)
     .write.format("delta").mode("overwrite")
     .option("replaceWhere", f"_ingest_month = '{month}'")
     .partitionBy("_ingest_month")
     .save(path))


def _merge(spark, source: DataFrame, month: str, path: str) -> dict:
    (DeltaTable.createIfNotExists(spark).location(path)
     .addColumns(SILVER_TRIPS).partitionedBy("start_date").execute())
    lo, hi = (d.strftime("%Y-%m-%d %H:%M:%S") for d in month_bounds_utc(month))
    in_month = (f"t.start_time >= timestamp'{lo} UTC' AND t.start_time < timestamp'{hi} UTC'"
                f" AND t.start_date BETWEEN date'{lo[:10]}' AND date'{hi[:10]}'")
    (DeltaTable.forPath(spark, path).alias("t")
     .merge(source.alias("s"), "t.trip_id = s.trip_id")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .whenNotMatchedBySourceDelete(condition=in_month)
     .execute())
    m = last_metrics(spark, path)
    return {
        "lignes_inserees": int(m["numTargetRowsInserted"]),
        "lignes_mises_a_jour": int(m["numTargetRowsUpdated"]),
        "lignes_supprimees": int(m["numTargetRowsDeleted"]),
    }


def _write_report(report: dict, data_dir: Path, started: datetime) -> Path:
    out = reports_dir(data_dir)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"silver_trips_{report['month']}_{started:%Y%m%dT%H%M%S%fZ}.json"
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    return path


def build(spark, month: str, data_dir: Path = DATA_DIR,
          max_reject_rate: float = MAX_REJECT_RATE) -> dict:
    """Construit Silver pour un mois ; renvoie le rapport qualité (aussi écrit sur disque)."""
    month_arg(month)
    t0, started = time.monotonic(), datetime.now(timezone.utc)
    if not DeltaTable.isDeltaTable(spark, bronze_trips(data_dir)):
        raise SystemExit(f"table Bronze absente : lancer make bronze MONTH={month}")
    bronze = spark.read.format("delta").load(bronze_trips(data_dir))
    checked = _checked(bronze.where(F.col("_ingest_month") == month), started.date())

    report = {"table": "silver.trips", "month": month, "statut": "ok",
              "debut": started.isoformat(timespec="seconds"), **_summarize(checked)}
    # Un lot vide effacerait tout le mois dans Silver : on s'arrête avant d'écrire.
    if report["lignes_lues"] == 0:
        raise SystemExit(f"aucune ligne Bronze pour {month} : lancer make bronze MONTH={month}")
    rate = report["lignes_rejetees"] / report["lignes_lues"]
    report["taux_rejet"] = round(rate, 6)
    if rate > max_reject_rate:
        report["statut"] = "echec"
        report["duree_s"] = round(time.monotonic() - t0, 1)
        path = _write_report(report, data_dir, started)
        raise SystemExit(f"{rate:.2%} de lignes rejetées (seuil {max_reject_rate:.2%}) : "
                         f"Silver inchangé, voir {path}")

    _write_rejected(checked, month, silver_rejected(data_dir))
    source = _merge_source(bronze, checked, month, started.date())
    report.update(_merge(spark, source, month, silver_trips(data_dir)))
    report["lignes_ecrites"] = report["lignes_inserees"] + report["lignes_mises_a_jour"]
    report["duree_s"] = round(time.monotonic() - t0, 1)
    report["rapport"] = str(_write_report(report, data_dir, started))
    return report


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--month", required=True, type=month_arg, help="mois AAAAMM, ex. 202611")
    args = p.parse_args(argv)
    spark = spark_session(f"silver_trips_{args.month}")
    try:
        print(json.dumps(build(spark, args.month), indent=2, ensure_ascii=False))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
