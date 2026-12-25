
"""Tests du chargement des données historiques M4."""

from pathlib import Path

import pandas as pd
import pytest

from dashboard.data_loader import (
    load_gold_hourly,
    validate_gold_columns,
    validate_gold_values,
    validate_gold_keys,
    load_validated_gold_hourly,
)


SAMPLE_PATH = (
    Path(__file__).resolve().parents[1]
    / "contracts"
    / "samples"
    / "gold_hourly_sample.parquet"
)


@pytest.fixture
def gold_df():
    """Charge un échantillon indépendant pour chaque test."""
    return load_gold_hourly(SAMPLE_PATH)


def test_load_gold_hourly(gold_df):
    assert len(gold_df) == 1680
    assert gold_df["station_id"].nunique() == 5


def test_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_gold_hourly(tmp_path / "missing.parquet")


def test_valid_columns(gold_df):
    validate_gold_columns(gold_df)


def test_missing_column(gold_df):
    df = gold_df.drop(columns=["station_id"])

    with pytest.raises(ValueError, match="station_id"):
        validate_gold_columns(df)


def test_valid_values(gold_df):
    validate_gold_values(gold_df)


def test_negative_departures(gold_df):
    gold_df.loc[0, "departures"] = -1

    with pytest.raises(ValueError, match="departures"):
        validate_gold_values(gold_df)


def test_null_station_id(gold_df):
    gold_df.loc[0, "station_id"] = None

    with pytest.raises(ValueError, match="station_id"):
        validate_gold_values(gold_df)


def test_numeric_station_id(gold_df):
    gold_df.loc[0, "station_id"] = 5250.05

    with pytest.raises(ValueError, match="station_id"):
        validate_gold_values(gold_df)


def test_timestamp_without_timezone(gold_df):
    gold_df["hour_start"] = (
        gold_df["hour_start"].dt.tz_localize(None)
    )

    with pytest.raises(ValueError, match="UTC"):
        validate_gold_values(gold_df)


def test_unique_keys(gold_df):
    validate_gold_keys(gold_df)


def test_duplicate_keys(gold_df):
    df = pd.concat(
        [gold_df, gold_df.iloc[[0]]],
        ignore_index=True,
    )

    with pytest.raises(ValueError, match="dupliquées"):
        validate_gold_keys(df)


def test_validated_loading():
    df = load_validated_gold_hourly(SAMPLE_PATH)

    assert len(df) == 1680
    assert df["station_id"].nunique() == 5
    assert df["departures"].sum() == 16402
