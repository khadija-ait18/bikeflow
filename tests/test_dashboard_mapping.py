
"""Tests M4 de la correspondance et de l'agrégation des stations."""

from pathlib import Path

import pandas as pd
import pytest

from dashboard.data_loader import load_validated_gold_hourly
from dashboard.station_mapping import (
    load_station_mapping,
    validate_station_mapping,
    map_gold_stations,
    aggregate_gold_stations,
)


SAMPLE_PATH = (
    Path(__file__).resolve().parents[1]
    / "contracts"
    / "samples"
    / "gold_hourly_sample.parquet"
)

LAG_COLUMNS = [
    "departures_lag_1h",
    "departures_lag_24h",
    "departures_lag_168h",
    "arrivals_lag_1h",
    "arrivals_lag_24h",
    "arrivals_lag_168h",
]


@pytest.fixture
def gold_df():
    """Charge l'échantillon Gold réel."""
    return load_validated_gold_hourly(SAMPLE_PATH)


@pytest.fixture
def mapping_df():
    """Charge la table officielle de M2."""
    return load_station_mapping()


@pytest.fixture
def synthetic_mapping():
    """Correspondances fictives pour les cas particuliers."""

    return pd.DataFrame({
        "trip_station_id": pd.Series(
            ["1000.01", "1000.01_", "2000.01", "3000.01"],
            dtype="string",
        ),
        "gbfs_station_id": pd.Series(
            [
                "9999999999999999991",
                "9999999999999999991",
                "9999999999999999992",
                pd.NA,
            ],
            dtype="string",
        ),
    })


@pytest.fixture
def synthetic_gold(gold_df):
    """Construit quatre lignes Gold pour une même heure."""

    df = pd.concat(
        [gold_df.iloc[[0]].copy() for _ in range(4)],
        ignore_index=True,
    )

    df["station_id"] = [
        "1000.01",
        "1000.01_",
        "2000.01",
        "3000.01",
    ]

    df["departures"] = [10, 5, 8, 3]
    df["arrivals"] = [4, 6, 7, 2]

    df["temperature"] = 12.5
    df["precipitation"] = 0.4

    for column in LAG_COLUMNS:
        df[column] = pd.Series(
            [2, 3, 4, 1],
            dtype="Int64",
        )

    return df


# Tests du chargement et de la validation du mapping

def test_load_station_mapping(mapping_df):
    assert len(mapping_df) == 2448
    assert mapping_df["trip_station_id"].is_unique
    assert mapping_df["gbfs_station_id"].notna().sum() == 2436
    assert mapping_df["gbfs_station_id"].isna().sum() == 12


def test_mapping_identifiers_are_strings(mapping_df):
    assert mapping_df["trip_station_id"].map(
        lambda value: isinstance(value, str)
    ).all()

    assert mapping_df["gbfs_station_id"].dropna().map(
        lambda value: isinstance(value, str)
    ).all()


def test_missing_mapping_column(synthetic_mapping):
    mapping = synthetic_mapping.drop(
        columns=["gbfs_station_id"]
    )

    with pytest.raises(ValueError, match="manquantes"):
        validate_station_mapping(mapping)


def test_duplicate_historical_id(synthetic_mapping):
    mapping = pd.concat(
        [synthetic_mapping, synthetic_mapping.iloc[[0]]],
        ignore_index=True,
    )

    with pytest.raises(ValueError, match="dupliqués"):
        validate_station_mapping(mapping)


def test_null_historical_id(synthetic_mapping):
    synthetic_mapping.loc[0, "trip_station_id"] = pd.NA

    with pytest.raises(ValueError, match="trip_station_id"):
        validate_station_mapping(synthetic_mapping)


def test_numeric_gbfs_id(synthetic_mapping):
    synthetic_mapping["gbfs_station_id"] = (
        synthetic_mapping["gbfs_station_id"].astype(object)
    )

    synthetic_mapping.loc[0, "gbfs_station_id"] = 123456

    with pytest.raises(ValueError, match="gbfs_station_id"):
        validate_station_mapping(synthetic_mapping)


# Tests de la jointure

def test_real_gold_mapping(gold_df, mapping_df):
    result = map_gold_stations(gold_df, mapping_df)

    assert len(result) == len(gold_df)
    assert result["has_gbfs_mapping"].all()
    assert result["gbfs_station_id"].nunique() == 5


def test_mapping_preserves_totals(gold_df, mapping_df):
    result = map_gold_stations(gold_df, mapping_df)

    assert result["departures"].sum() == 16402
    assert result["arrivals"].sum() == 16473


def test_unmatched_station_is_preserved(
    synthetic_gold,
    synthetic_mapping,
):
    result = map_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    row = result.loc[
        result["station_id"] == "3000.01"
    ].iloc[0]

    assert pd.isna(row["gbfs_station_id"])
    assert not row["has_gbfs_mapping"]
    assert row["station_key"] == "3000.01"


def test_station_absent_from_mapping(
    synthetic_gold,
    synthetic_mapping,
):
    mapping = synthetic_mapping.iloc[:3]

    result = map_gold_stations(synthetic_gold, mapping)

    assert len(result) == len(synthetic_gold)

    row = result.loc[
        result["station_id"] == "3000.01"
    ].iloc[0]

    assert not row["has_gbfs_mapping"]
    assert row["station_key"] == "3000.01"


def test_suffix_is_not_removed(mapping_df):
    stations = mapping_df.set_index("trip_station_id")

    first = stations.loc["5303.06", "gbfs_station_id"]
    second = stations.loc["5303.06_", "gbfs_station_id"]

    assert pd.notna(first)
    assert pd.notna(second)
    assert first != second


# Tests de l'agrégation

def test_real_gold_aggregation(gold_df, mapping_df):
    result = aggregate_gold_stations(gold_df, mapping_df)

    assert len(result) == 1680
    assert result["station_key"].nunique() == 5
    assert result["departures"].sum() == 16402
    assert result["arrivals"].sum() == 16473


def test_multiple_historical_ids_are_aggregated(
    synthetic_gold,
    synthetic_mapping,
):
    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    assert len(result) == 3

    row = result.loc[
        result["station_key"] == "9999999999999999991"
    ].iloc[0]

    assert row["departures"] == 15
    assert row["arrivals"] == 10


def test_aggregation_preserves_totals(
    synthetic_gold,
    synthetic_mapping,
):
    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    assert result["departures"].sum() == (
        synthetic_gold["departures"].sum()
    )

    assert result["arrivals"].sum() == (
        synthetic_gold["arrivals"].sum()
    )


def test_aggregation_preserves_unmatched_station(
    synthetic_gold,
    synthetic_mapping,
):
    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    row = result.loc[
        result["station_key"] == "3000.01"
    ].iloc[0]

    assert not row["has_gbfs_mapping"]
    assert row["departures"] == 3
    assert row["arrivals"] == 2


def test_weather_is_not_summed(
    synthetic_gold,
    synthetic_mapping,
):
    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    row = result.loc[
        result["station_key"] == "9999999999999999991"
    ].iloc[0]

    assert row["temperature"] == pytest.approx(12.5)
    assert row["precipitation"] == pytest.approx(0.4)


def test_lags_are_summed(
    synthetic_gold,
    synthetic_mapping,
):
    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    row = result.loc[
        result["station_key"] == "9999999999999999991"
    ].iloc[0]

    for column in LAG_COLUMNS:
        assert row[column] == 5


def test_all_null_lags_are_preserved(
    synthetic_gold,
    synthetic_mapping,
):
    synthetic_gold.loc[
        [0, 1], "departures_lag_1h"
    ] = pd.NA

    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    row = result.loc[
        result["station_key"] == "9999999999999999991"
    ].iloc[0]

    assert pd.isna(row["departures_lag_1h"])


def test_partially_null_lags(
    synthetic_gold,
    synthetic_mapping,
):
    synthetic_gold.loc[0, "departures_lag_1h"] = pd.NA

    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    row = result.loc[
        result["station_key"] == "9999999999999999991"
    ].iloc[0]

    assert row["departures_lag_1h"] == 3


def test_aggregation_keys_are_unique(
    synthetic_gold,
    synthetic_mapping,
):
    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    assert not result.duplicated(
        subset=[
            "station_key",
            "has_gbfs_mapping",
            "hour_start",
        ]
    ).any()


@pytest.mark.parametrize(
    "column, conflicting_value",
    [
        ("temperature", 30.0),
        ("precipitation", 5.0),
    ],
)
def test_weather_conflicting_values(
    synthetic_gold,
    synthetic_mapping,
    column,
    conflicting_value,
):
    """Rejette les valeurs météo contradictoires."""

    synthetic_gold.loc[1, column] = conflicting_value

    with pytest.raises(
        ValueError,
        match="Valeurs météo contradictoires",
    ):
        aggregate_gold_stations(
            synthetic_gold,
            synthetic_mapping,
        )


def test_all_null_weather_is_preserved(
    synthetic_gold,
    synthetic_mapping,
):
    """Conserve NULL si aucune valeur météo n'est disponible."""

    synthetic_gold.loc[
        [0, 1], ["temperature", "precipitation"]
    ] = float("nan")

    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    row = result.loc[
        result["station_key"] == "9999999999999999991"
    ].iloc[0]

    assert pd.isna(row["temperature"])
    assert pd.isna(row["precipitation"])


def test_weather_with_missing_values(
    synthetic_gold,
    synthetic_mapping,
):
    """Conserve la valeur météo disponible lors de l'agrégation."""

    synthetic_gold.loc[0, "temperature"] = float("nan")
    synthetic_gold.loc[0, "precipitation"] = float("nan")

    result = aggregate_gold_stations(
        synthetic_gold,
        synthetic_mapping,
    )

    row = result.loc[
        result["station_key"] == "9999999999999999991"
    ].iloc[0]

    assert row["temperature"] == pytest.approx(12.5)
    assert row["precipitation"] == pytest.approx(0.4)
