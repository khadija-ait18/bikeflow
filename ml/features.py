"""Construction de variables M3 à partir de `gold.hourly`, sans fuite temporelle."""
from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path

import pandas as pd

BASE_COLUMNS = {
    "station_id", "hour_start", "hour_local", "departures", "arrivals",
    "departures_lag_1h", "departures_lag_24h", "departures_lag_168h",
    "arrivals_lag_1h", "arrivals_lag_24h", "arrivals_lag_168h",
}
LAG_COLUMNS = [
    "departures_lag_1h", "departures_lag_24h", "departures_lag_168h",
    "arrivals_lag_1h", "arrivals_lag_24h", "arrivals_lag_168h",
]
ROLLING_COLUMNS = [
    "departures_mean_past_24h", "departures_mean_past_168h",
    "arrivals_mean_past_24h", "arrivals_mean_past_168h",
]
FEATURE_COLUMNS = [
    "station_id", "weekday_local", "hour_local_num", "is_weekend", "utc_offset_minutes",
    *LAG_COLUMNS, *ROLLING_COLUMNS,
]
TARGET_COLUMNS = ["departures", "arrivals"]


def _local_parts(value: str) -> tuple[int, int, int]:
    local = datetime.fromisoformat(str(value))
    offset = local.utcoffset()
    return local.weekday(), local.hour, int(offset.total_seconds() // 60) if offset else 0


def build_features(data: pd.DataFrame) -> pd.DataFrame:
    """Retourne les cibles et variables autorisées pour chaque station/heure.

    Les lags fournis par `gold.hourly` ne contiennent que le passé. Les moyennes glissantes
    sont calculées après tri, avec un décalage d'une ligne par station avant toute fenêtre :
    la valeur de l'heure cible n'entre donc jamais dans ses propres variables.

    Les colonnes `temperature` et `precipitation` de Gold sont volontairement exclues : elles
    représentent la météo observée. Elles ne pourront être ajoutées qu'à partir d'une prévision
    météo archivées telle qu'elle était disponible à l'heure de décision.
    """
    missing = BASE_COLUMNS - set(data.columns)
    if missing:
        raise ValueError(f"Colonnes manquantes dans gold.hourly : {sorted(missing)}")
    frame = data.copy()
    frame["station_id"] = frame["station_id"].astype(str)
    frame["hour_start"] = pd.to_datetime(frame["hour_start"], utc=True, errors="raise")
    if frame[["station_id", "hour_start"]].duplicated().any():
        raise ValueError("gold.hourly contient plusieurs lignes par station et heure")
    frame = frame.sort_values(["station_id", "hour_start"]).reset_index(drop=True)

    parts = frame["hour_local"].map(_local_parts)
    frame["weekday_local"] = parts.map(lambda x: x[0]).astype("int8")
    frame["hour_local_num"] = parts.map(lambda x: x[1]).astype("int8")
    frame["utc_offset_minutes"] = parts.map(lambda x: x[2]).astype("int16")
    frame["is_weekend"] = frame["weekday_local"].isin([5, 6]).astype("int8")

    for target in TARGET_COLUMNS:
        past = frame.groupby("station_id", sort=False)[target].shift(1)
        for window in (24, 168):
            name = f"{target}_mean_past_{window}h"
            frame[name] = (past.groupby(frame["station_id"], sort=False)
                           .rolling(window=window, min_periods=1).mean()
                           .reset_index(level=0, drop=True)
                           .sort_index())

    output_columns = [
        "station_id", "hour_start", "hour_local", *FEATURE_COLUMNS[1:], *TARGET_COLUMNS,
    ]
    return frame[output_columns]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="fichier conforme à gold.hourly (Parquet ou CSV)")
    parser.add_argument("--output", type=Path, default=Path("data/m3/features_sample.csv"))
    args = parser.parse_args(argv)
    if args.input.suffix.lower() == ".parquet":
        data = pd.read_parquet(args.input)
    elif args.input.suffix.lower() == ".csv":
        data = pd.read_csv(args.input)
    else:
        parser.error("l’entrée doit être .parquet ou .csv")
    result = build_features(data)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    if args.output.suffix.lower() == ".parquet":
        result.to_parquet(args.output, index=False)
    else:
        result.to_csv(args.output, index=False)
    print(f"{len(result)} lignes de features écrites dans {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
