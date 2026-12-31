"""Éléments communs aux jobs du lakehouse : chemins, mois, session Spark. Propriétaire : M2."""
from __future__ import annotations

import argparse
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

DATA_DIR = Path(os.environ.get("BIKEFLOW_DATA_DIR", Path(__file__).resolve().parents[1] / "data"))
LOCAL_TZ = ZoneInfo("America/New_York")
SESSION_TZ = "UTC"   # fuseau de toute session Spark du projet (docs/lakehouse.md, section 4)


def raw_month_dir(data_dir: Path, month: str) -> Path:
    return data_dir / "raw" / "trips" / month


def bronze_trips(data_dir: Path) -> str:
    return str(data_dir / "lakehouse" / "bronze" / "trips")


def silver_trips(data_dir: Path) -> str:
    return str(data_dir / "lakehouse" / "silver" / "trips")


def silver_rejected(data_dir: Path) -> str:
    return str(data_dir / "lakehouse" / "silver" / "trips_rejected")


def reports_dir(data_dir: Path) -> Path:
    return data_dir / "lakehouse" / "_reports"


def month_arg(value: str) -> str:
    """Valide un mois AAAAMM (type argparse) ; la valeur est ensuite insérée dans des filtres SQL."""
    if not re.fullmatch(r"20\d{2}(0[1-9]|1[0-2])", value):
        raise argparse.ArgumentTypeError(f"mois attendu au format AAAAMM (ex. 202611), reçu : {value!r}")
    return value


def month_bounds_local(month: str) -> tuple[datetime, datetime]:
    """Bornes [début, fin[ du mois à New York."""
    y, m = int(month[:4]), int(month[4:])
    nxt = (y + 1, 1) if m == 12 else (y, m + 1)
    return datetime(y, m, 1, tzinfo=LOCAL_TZ), datetime(*nxt, 1, tzinfo=LOCAL_TZ)


def month_bounds_utc(month: str) -> tuple[datetime, datetime]:
    """Mêmes bornes en UTC : 202611 → [2026-11-01T04:00Z, 2026-12-01T05:00Z[."""
    start, end = month_bounds_local(month)
    return start.astimezone(timezone.utc), end.astimezone(timezone.utc)


def spark_session(app_name: str, conf: dict[str, str] | None = None):
    """Session Spark commune aux jobs et aux tests, toujours en UTC.

    Le fuseau est fixé ici, et pas seulement dans spark-defaults.conf : `to_date`, `date_trunc` et
    la lecture d'un horodatage en texte en dépendent, donc `start_time` et `hour_date` aussi.
    """
    from pyspark.sql import SparkSession
    builder = SparkSession.builder.appName(app_name)
    for key, value in {**(conf or {}), "spark.sql.session.timeZone": SESSION_TZ}.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def last_metrics(spark, path: str) -> dict:
    """Mesures (operationMetrics) de la dernière écriture Delta d'une table."""
    from delta.tables import DeltaTable
    return dict(DeltaTable.forPath(spark, path).history(1).first()["operationMetrics"])
