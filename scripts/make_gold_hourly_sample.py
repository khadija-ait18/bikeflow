#!/usr/bin/env python3
"""Échantillon gold.hourly pour M3 : 5 stations × 14 jours, calculé sur de VRAIS trajets.

À lancer dans le conteneur Spark, après download_trips.py. Les départs par
station viennent de la table locale data/reference/station_mapping_AAAAMM.csv (make station-mapping) :
    docker compose exec spark python scripts/make_gold_hourly_sample.py --month 202611

Étapes : CSV → to_silver() → lignes conformes → build_hourly() sur tout le mois (grille
dense, lags complets) → filtre sur 5 stations et 14 jours → contracts/samples/.
Stations : rangs 1, 10, 100, 500 et 1000 par nombre de départs parmi les stations NYC
appariées à GBFS (de la plus chargée à une station peu active). Météo : nulle.
Propriétaire : M2.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse.gold.hourly_transform import build_hourly  # noqa: E402
from lakehouse.jobs import spark_session  # noqa: E402
from lakehouse.silver.trips_transform import quality_issues, read_raw_csv, to_silver  # noqa: E402
from lakehouse.stations import local_station_mapping, read_station_mapping  # noqa: E402

DATA = Path(os.environ.get("BIKEFLOW_DATA_DIR", ROOT / "data"))
RANKS = (1, 10, 100, 500, 1000)
LAG_COLS = [f"{k}_lag_{h}h" for k in ("departures", "arrivals") for h in (1, 24, 168)]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--month", default="202611")
    p.add_argument("--grid-start", default="2026-11-01 04:00:00", help="1re heure UTC complète du mois")
    p.add_argument("--grid-end", default="2026-12-01 05:00:00")
    p.add_argument("--window-start", default="2026-11-09 00:00:00", help="≥ grid-start + 168 h")
    p.add_argument("--days", type=int, default=14)
    p.add_argument("--out-dir", type=Path, default=ROOT / "contracts" / "samples")
    args = p.parse_args(argv)

    mapping_file = local_station_mapping(DATA, args.month)
    if not mapping_file.is_file():
        raise SystemExit(f"{mapping_file} absent : lancer make station-mapping MONTH={args.month}")
    mapping = read_station_mapping(mapping_file)

    spark = spark_session("gold_hourly_sample")

    raw = read_raw_csv(spark, str(DATA / "raw" / "trips" / args.month / "csv" / "*.csv"))
    silver = to_silver(raw, date.today())
    ok = silver.where(F.size(quality_issues(F.col("*"))) == 0).cache()

    eligible = mapping[(mapping["station_kind"] == "nyc") & (mapping["match_method"] == "short_name")]
    ranked = eligible.sort_values(["n_departures", "trip_station_id"], ascending=[False, True]).reset_index(drop=True)
    chosen = ranked.iloc[[r - 1 for r in RANKS]]
    print(chosen[["trip_station_id", "trip_station_name", "n_departures", "n_arrivals"]].to_string(index=False))
    stations = spark.createDataFrame([(s,) for s in chosen["trip_station_id"]], "station_id string")

    hourly = build_hourly(ok, stations, args.grid_start, args.grid_end)
    w_start = pd.Timestamp(args.window_start)
    w_end = w_start + pd.Timedelta(days=args.days)
    sample = (hourly.where((F.col("hour_start") >= F.lit(str(w_start)).cast("timestamp"))
                           & (F.col("hour_start") < F.lit(str(w_end)).cast("timestamp")))
                    .orderBy("station_id", "hour_start"))
    pdf = sample.toPandas()

    # Types explicites : horodatage UTC avec fuseau, entiers nullables pour les lags
    pdf["hour_start"] = pd.to_datetime(pdf["hour_start"]).dt.tz_localize("UTC")
    for c in ["departures", "arrivals"]:
        pdf[c] = pdf[c].astype("int64")
    for c in LAG_COLS:
        pdf[c] = pdf[c].astype("Int64")
    for c in ["temperature", "precipitation"]:
        pdf[c] = pdf[c].astype("float64")
    expected = len(RANKS) * args.days * 24
    assert len(pdf) == expected, (len(pdf), expected)
    assert not pdf[LAG_COLS].isna().any().any(), "lags nuls dans la fenêtre : historique insuffisant"

    args.out_dir.mkdir(parents=True, exist_ok=True)
    pdf.to_parquet(args.out_dir / "gold_hourly_sample.parquet", index=False)
    csv = pdf.copy()
    csv["hour_start"] = csv["hour_start"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    csv["hour_date"] = csv["hour_date"].astype(str)
    csv.to_csv(args.out_dir / "gold_hourly_sample.csv", index=False)

    # 24 lignes (1 station, 1 jour) au format JSON du contrat
    one = csv[csv["station_id"] == chosen["trip_station_id"].iloc[0]].head(24)
    with open(ROOT / "contracts" / "gold.hourly" / "sample.jsonl", "w") as f:
        f.write(one.to_json(orient="records", lines=True))

    print(f"{len(pdf)} lignes ; départs : {pdf['departures'].sum()} ; arrivées : {pdf['arrivals'].sum()}")
    print(pdf.groupby("station_id")[["departures", "arrivals"]].agg(["sum", "mean", "max"]))
    for name in ("gold_hourly_sample.parquet", "gold_hourly_sample.csv"):
        print(name, (args.out_dir / name).stat().st_size, "octets")
    return 0


if __name__ == "__main__":
    sys.exit(main())
