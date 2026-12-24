"""CSV mensuels Citi Bike → table Delta Bronze. Propriétaire : M2.

    make bronze MONTH=202611
    python -m lakehouse.bronze.ingest_trips --month 202611      (dans le conteneur Spark)

Les 13 colonnes du CSV sont gardées en texte, sans transformation. Relancer un mois remplace
sa partition `_ingest_month` (replaceWhere) : aucun doublon, autres mois intacts.
Les contrôles de complétude passent AVANT l'écriture : en cas d'échec, la table ne change pas.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.jobs import (DATA_DIR, bronze_trips, last_metrics, month_arg, raw_month_dir,
                            spark_session)
from lakehouse.schemas import BRONZE_TRIPS, RAW_TRIP_COLUMNS
from lakehouse.silver.trips_transform import read_raw_csv


def check_files(month_dir: Path, month: str) -> dict:
    """Vérifie les CSV par rapport au manifeste (mois, noms, tailles, en-têtes) et renvoie celui-ci.

    L'en-tête est contrôlé ici car Spark, avec un schéma imposé, lit les colonnes par position
    et ignorerait un changement d'ordre.
    """
    path = month_dir / "manifest.json"
    if not path.is_file():
        raise SystemExit(f"{path} absent : lancer python scripts/download_trips.py {month}")
    manifest = json.loads(path.read_text())
    if manifest["month"] != month:
        raise SystemExit(f"{path} décrit le mois {manifest['month']}, pas {month}")
    expected = {f["name"]: f["size_bytes"] for f in manifest["csv_files"]}
    found = {p.name: p.stat().st_size for p in (month_dir / "csv").glob("*.csv")}
    if not found or found != expected:
        raise SystemExit(f"CSV différents du manifeste : attendu {expected}, trouvé {found}")
    for name in found:
        with (month_dir / "csv" / name).open(newline="", encoding="utf-8-sig") as f:
            header = next(csv.reader(f), [])
        if header != RAW_TRIP_COLUMNS:
            raise SystemExit(f"en-tête inattendu dans {name} : {header}")
    return manifest


def ingest(spark, month: str, data_dir: Path = DATA_DIR) -> dict:
    """Charge un mois en Bronze et renvoie les mesures de l'exécution."""
    month_arg(month)
    t0 = time.monotonic()
    month_dir = raw_month_dir(data_dir, month)
    manifest = check_files(month_dir, month)
    raw = read_raw_csv(spark, str(month_dir / "csv" / "*.csv"))

    n_read, n_expected = raw.count(), manifest["csv_total_data_rows"]
    if n_read != n_expected:
        raise SystemExit(f"{n_read} lignes lues, {n_expected} annoncées par le manifeste")

    bronze = (raw
              .withColumn("_source_file", F.col("_metadata.file_name"))
              .withColumn("_ingest_ts", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
              .withColumn("_ingest_month", F.lit(month))
              .withColumn("_manifest_sha256", F.lit(manifest["archive"]["sha256"]))
              .select(BRONZE_TRIPS.names))
    path = bronze_trips(data_dir)
    (bronze.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"_ingest_month = '{month}'")
     .partitionBy("_ingest_month")
     .save(path))

    m = last_metrics(spark, path)
    return {
        "table": path, "month": month, "lignes_lues": n_read,
        "lignes_ecrites": int(m["numOutputRows"]), "fichiers": int(m["numFiles"]),
        "octets": int(m["numOutputBytes"]), "duree_s": round(time.monotonic() - t0, 1),
    }


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--month", required=True, type=month_arg, help="mois AAAAMM, ex. 202611")
    args = p.parse_args(argv)
    spark = spark_session(f"bronze_trips_{args.month}")
    try:
        print(json.dumps(ingest(spark, args.month), indent=2, ensure_ascii=False))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
