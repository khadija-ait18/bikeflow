
"""Correspondance des stations historiques et GBFS pour le dashboard."""

from pathlib import Path

import pandas as pd

from lakehouse.stations import read_station_mapping
from dashboard.data_loader import (
    validate_gold_values,
    validate_gold_keys,
)


def load_station_mapping(
    file_path: str | Path | None = None,
) -> pd.DataFrame:
    """Charge la table de correspondance fournie par M2."""

    if file_path is None:
        mapping = read_station_mapping()
    else:
        mapping = read_station_mapping(Path(file_path))

    validate_station_mapping(mapping)

    return mapping


def validate_station_mapping(mapping: pd.DataFrame) -> None:
    """Vérifie les propriétés nécessaires à la jointure M4."""

    required_columns = {
        "trip_station_id",
        "gbfs_station_id",
    }

    missing_columns = required_columns - set(mapping.columns)

    if missing_columns:
        raise ValueError(
            "Colonnes de correspondance manquantes : "
            + ", ".join(sorted(missing_columns))
        )

    if mapping["trip_station_id"].isna().any():
        raise ValueError(
            "trip_station_id ne doit pas contenir de valeurs nulles"
        )

    if not mapping["trip_station_id"].map(
        lambda value: isinstance(value, str) and bool(value.strip())
    ).all():
        raise ValueError(
            "trip_station_id doit être une chaîne non vide"
        )

    if mapping["trip_station_id"].duplicated().any():
        raise ValueError(
            "Identifiants historiques dupliqués dans le mapping"
        )

    matched_ids = mapping["gbfs_station_id"].dropna()

    if not matched_ids.map(
        lambda value: isinstance(value, str) and bool(value.strip())
    ).all():
        raise ValueError(
            "gbfs_station_id doit être une chaîne non vide"
        )


def map_gold_stations(
    gold: pd.DataFrame,
    mapping: pd.DataFrame,
) -> pd.DataFrame:
    """Associe les identifiants historiques aux identifiants GBFS."""

    validate_gold_values(gold)
    validate_gold_keys(gold)
    validate_station_mapping(mapping)

    mapping_columns = [
        "trip_station_id",
        "gbfs_station_id",
    ]

    result = gold.merge(
        mapping[mapping_columns],
        left_on="station_id",
        right_on="trip_station_id",
        how="left",
        validate="many_to_one",
    )

    # Identifier les stations disposant d'une correspondance GBFS.
    result["has_gbfs_mapping"] = (
        result["gbfs_station_id"].notna()
    )

    # Conserver les identifiants historiques sans correspondance.
    result["station_key"] = (
        result["gbfs_station_id"].fillna(result["station_id"])
    )

    return result


def aggregate_gold_stations(
    gold: pd.DataFrame,
    mapping: pd.DataFrame,
) -> pd.DataFrame:
    """Agrège les données historiques par station et par heure."""

    mapped = map_gold_stations(gold, mapping)

    group_columns = [
        "station_key",
        "has_gbfs_mapping",
        "hour_start",
    ]

    weather_columns = [
        "temperature",
        "precipitation",
    ]

    sum_columns = [
        "departures",
        "arrivals",
        "departures_lag_1h",
        "departures_lag_24h",
        "departures_lag_168h",
        "arrivals_lag_1h",
        "arrivals_lag_24h",
        "arrivals_lag_168h",
    ]

    first_columns = [
        "hour_local",
        "hour_date",
        "temperature",
        "precipitation",
    ]

    # Réutiliser le même regroupement pour tous les calculs.
    grouped = mapped.groupby(
        group_columns,
        dropna=False,
    )

    # Vérifier la cohérence météo avant l'agrégation.
    distinct_weather = (
        grouped[weather_columns]
        .nunique(dropna=True)
    )

    if (distinct_weather > 1).any(axis=None):
        raise ValueError(
            "Valeurs météo contradictoires pour une même "
            "station et une même heure"
        )

    # Somme native Pandas : conserver NULL lorsque
    # toutes les valeurs d'un groupe sont manquantes.
    summed = grouped[sum_columns].sum(min_count=1)

    # Conserver la première valeur non nulle.
    metadata = grouped[first_columns].first()

    # Réunir les résultats selon leur index de regroupement.
    result = pd.concat(
        [summed, metadata],
        axis=1,
    ).reset_index()

    return result