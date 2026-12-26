#!/usr/bin/env python3
"""Tables de correspondance des stations (trajets ↔ GBFS).

    make station-mapping MONTH=202611
    python scripts/make_station_mapping.py --month 202611       (dans le conteneur Spark)

Entrées : CSV du mois (scripts/download_trips.py) et dernier instantané GBFS
station_information (scripts/download_gbfs.py). Une ligne par station vue dans les trajets.
Sorties :
- reference/station_mapping.csv, versionnée : identifiants et attributs GBFS seulement ;
- data/reference/station_mapping_AAAAMM.csv, locale : en plus, comptes et mesures des trajets.
Logique reprise du notebook 02, section 11. Colonnes et résultats : docs/station_mapping.md.
Propriétaire : M2.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame, functions as F  # noqa: E402

from lakehouse.bronze.ingest_trips import check_files  # noqa: E402
from lakehouse.jobs import DATA_DIR, month_arg, raw_month_dir, spark_session  # noqa: E402
from lakehouse.silver.trips_transform import read_raw_csv, to_silver  # noqa: E402
from lakehouse.stations import STATION_MAPPING, local_station_mapping  # noqa: E402

GBFS_FILE = DATA_DIR / "raw" / "gbfs" / "station_information_latest.json"
GBFS_COLUMNS = ["gbfs_station_id", "gbfs_short_name", "gbfs_name", "gbfs_lat", "gbfs_lon",
                "gbfs_capacity", "gbfs_region_id"]
COLUMNS = [
    "trip_station_id", "trip_station_name", "station_kind", "matched", "match_method",
    *GBFS_COLUMNS[:3], "name_equal", *GBFS_COLUMNS[3:],
    "trip_lat_median", "trip_lng_median", "distance_m", "n_departures", "n_arrivals", "n_trips",
    "nearest_gbfs_short_name", "nearest_gbfs_name", "nearest_distance_m",
    "source_month", "gbfs_last_updated",
]
# Colonnes versionnées : rien qui soit calculé à partir des trajets (dépôt public, licence Citi Bike)
PUBLIC_COLUMNS = [
    "trip_station_id", "match_method", "gbfs_station_id", "gbfs_short_name", "gbfs_name",
    "gbfs_lat", "gbfs_lon", "gbfs_capacity", "source_month", "gbfs_last_updated",
]


def station_kind(station_id: str) -> str:
    """nyc, jersey_city, hoboken ou internal (ateliers, entrepôts, identifiant fictif 1234.56)."""
    if station_id != "1234.56" and re.fullmatch(r"\d{4}\.\d{1,2}_?", station_id):
        return "nyc"
    return {"JC": "jersey_city", "HB": "hoboken"}.get(station_id[:2], "internal")


def haversine_m(lat1, lng1, lat2, lng2):
    lat1, lng1, lat2, lng2 = map(np.radians, (lat1, lng1, lat2, lng2))
    a = (np.sin((lat2 - lat1) / 2) ** 2
         + np.cos(lat1) * np.cos(lat2) * np.sin((lng2 - lng1) / 2) ** 2)
    return 2 * 6371000.0 * np.arcsin(np.sqrt(a))


def station_stats(raw: DataFrame) -> pd.DataFrame:
    """Par station des trajets : nom, volumes, position médiane des départs (sinon des arrivées)."""
    trips = to_silver(raw, date.today(), keep=["start_station_name", "end_station_name"])

    def ends(side: str) -> DataFrame:
        return trips.select(F.col(f"{side}_station_id").alias("trip_station_id"),
                            F.col(f"{side}_station_name").alias("name"),
                            F.col(f"{side}_lat").alias("lat"), F.col(f"{side}_lng").alias("lng"),
                            F.lit(side == "start").alias("is_dep"))

    def median(c: str):
        return F.coalesce(F.percentile_approx(F.when(F.col("is_dep"), F.col(c)), 0.5),
                          F.percentile_approx(F.when(~F.col("is_dep"), F.col(c)), 0.5))

    return (ends("start").unionByName(ends("end")).where("trip_station_id IS NOT NULL")
            .groupBy("trip_station_id")
            .agg(F.min("name").alias("trip_station_name"),
                 median("lat").alias("trip_lat_median"), median("lng").alias("trip_lng_median"),
                 F.count_if("is_dep").alias("n_departures"),
                 F.count_if(~F.col("is_dep")).alias("n_arrivals"))
            .toPandas())


def gbfs_table(payload: dict) -> pd.DataFrame:
    g = pd.DataFrame(
        [(s["station_id"], s["short_name"], s["name"], float(s["lat"]), float(s["lon"]),
          int(s.get("capacity") or 0), s.get("region_id")) for s in payload["data"]["stations"]],
        columns=GBFS_COLUMNS)
    if g["gbfs_short_name"].duplicated().any():
        raise SystemExit("short_name GBFS en double : correspondance ambiguë")
    return g


def build_mapping(stats: pd.DataFrame, payload: dict, month: str) -> pd.DataFrame:
    """Apparie par `short_name` exact, à défaut par nom identique s'il est unique dans GBFS."""
    g = gbfs_table(payload)
    m = stats.merge(g, how="left", left_on="trip_station_id", right_on="gbfs_short_name")
    m["match_method"] = pd.Series(np.where(m["gbfs_station_id"].notna(), "short_name", None),
                                  index=m.index, dtype=object)
    gbfs_names = g["gbfs_name"].str.strip()
    for i in m.index[m["match_method"].isna()]:
        hit = g[gbfs_names == str(m.at[i, "trip_station_name"]).strip()]
        if len(hit) == 1:
            for c in GBFS_COLUMNS:
                m.at[i, c] = hit.iloc[0][c]
            m.at[i, "match_method"] = "name"
    m["matched"] = m["match_method"].notna()
    m["name_equal"] = m["trip_station_name"] == m["gbfs_name"]
    m["distance_m"] = haversine_m(m["trip_lat_median"], m["trip_lng_median"],
                                  m["gbfs_lat"], m["gbfs_lon"]).round(1)

    # Non-appariés : station GBFS la plus proche, un indice et PAS une correspondance
    m["nearest_gbfs_short_name"] = pd.Series(index=m.index, dtype=object)
    m["nearest_gbfs_name"] = pd.Series(index=m.index, dtype=object)
    m["nearest_distance_m"] = np.nan
    for i in m.index[~m["matched"] & m["trip_lat_median"].notna()]:
        d = haversine_m(m.at[i, "trip_lat_median"], m.at[i, "trip_lng_median"],
                        g["gbfs_lat"], g["gbfs_lon"])
        j = d.idxmin()
        m.at[i, "nearest_gbfs_short_name"] = g.at[j, "gbfs_short_name"]
        m.at[i, "nearest_gbfs_name"] = g.at[j, "gbfs_name"]
        m.at[i, "nearest_distance_m"] = round(float(d[j]), 1)

    m["station_kind"] = m["trip_station_id"].map(station_kind)
    m["n_trips"] = m["n_departures"] + m["n_arrivals"]
    m["source_month"] = month
    m["gbfs_last_updated"] = datetime.fromtimestamp(payload["last_updated"], timezone.utc).isoformat()
    m["gbfs_capacity"] = m["gbfs_capacity"].astype("Int64")
    # Ordre total : deux générations identiques donnent le même fichier, donc un diff git lisible
    return (m.sort_values(["n_trips", "trip_station_id"], ascending=[False, True])[COLUMNS]
            .reset_index(drop=True))


def public_mapping(mapping: pd.DataFrame) -> pd.DataFrame:
    """Version partagée par git. Triée par identifiant : l'ordre par volume révélerait le trafic."""
    return mapping[PUBLIC_COLUMNS].sort_values("trip_station_id").reset_index(drop=True)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--month", required=True, type=month_arg, help="mois AAAAMM, ex. 202611")
    p.add_argument("--gbfs-file", type=Path, default=GBFS_FILE, help="instantané station_information")
    p.add_argument("--out", type=Path, default=STATION_MAPPING, help="table versionnée")
    args = p.parse_args(argv)

    if not args.gbfs_file.is_file():
        raise SystemExit(f"{args.gbfs_file} absent : lancer python scripts/download_gbfs.py")
    month_dir = raw_month_dir(DATA_DIR, args.month)
    check_files(month_dir, args.month)
    payload = json.loads(args.gbfs_file.read_text())

    spark = spark_session(f"station_mapping_{args.month}")
    try:
        stats = station_stats(read_raw_csv(spark, str(month_dir / "csv" / "*.csv")))
    finally:
        spark.stop()
    mapping = build_mapping(stats, payload, args.month)
    local = local_station_mapping(DATA_DIR, args.month)
    for path, table in ((local, mapping), (args.out, public_mapping(mapping))):
        path.parent.mkdir(parents=True, exist_ok=True)
        table.to_csv(path, index=False, lineterminator="\n")

    methods = mapping["match_method"].value_counts()
    print(f"{len(mapping)} stations ; appariées par short_name : {methods.get('short_name', 0)}, "
          f"par nom : {methods.get('name', 0)} ; sans correspondance : {(~mapping['matched']).sum()}")
    print(f"locale, avec les comptes : {local} ({local.stat().st_size / 1e6:.2f} Mo)")
    print(f"versionnée, sans compte : {args.out} ({args.out.stat().st_size / 1e6:.2f} Mo)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
