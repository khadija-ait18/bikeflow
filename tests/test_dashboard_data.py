
"""Tests du chargement des données historiques M4."""

from datetime import date, timedelta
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


# Tests du chargement Parquet

def test_load_gold_hourly(gold_df):
    assert len(gold_df) == 1680
    assert gold_df["station_id"].nunique() == 5


def test_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_gold_hourly(tmp_path / "missing.parquet")


# Tests des colonnes obligatoires

def test_valid_columns(gold_df):
    validate_gold_columns(gold_df)


def test_missing_column(gold_df):
    df = gold_df.drop(columns=["station_id"])

    with pytest.raises(ValueError, match="station_id"):
        validate_gold_columns(df)


# Tests des valeurs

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


# Tests de l'unicité des clés

def test_unique_keys(gold_df):
    validate_gold_keys(gold_df)


def test_duplicate_keys(gold_df):
    df = pd.concat(
        [gold_df, gold_df.iloc[[0]]],
        ignore_index=True,
    )

    with pytest.raises(ValueError, match="dupliquées"):
        validate_gold_keys(df)


# Test du chargement avec validation complète M4

def test_validated_loading():
    df = load_validated_gold_hourly(SAMPLE_PATH)

    assert len(df) == 1680
    assert df["station_id"].nunique() == 5
    assert df["departures"].sum() == 16402


# Nouveaux tests J2 : validation de hour_date

def test_valid_hour_date(gold_df):
    validate_gold_values(gold_df)

    assert gold_df["hour_date"].eq(
        gold_df["hour_start"].dt.date
    ).all()


def test_null_hour_date(gold_df):
    gold_df.loc[0, "hour_date"] = None

    with pytest.raises(ValueError, match="hour_date"):
        validate_gold_values(gold_df)


def test_invalid_hour_date_type(gold_df):
    gold_df.loc[0, "hour_date"] = "2026-11-09"

    with pytest.raises(ValueError, match="hour_date"):
        validate_gold_values(gold_df)


def test_inconsistent_hour_date(gold_df):
    gold_df.loc[0, "hour_date"] = (
        gold_df.loc[0, "hour_date"] + timedelta(days=1)
    )

    with pytest.raises(ValueError, match="UTC"):
        validate_gold_values(gold_df)


def test_hour_date_uses_utc_not_local_time(gold_df):
    assert gold_df.loc[0, "hour_date"] == date(2026, 11, 9)

    local_date = (
        gold_df["hour_start"]
        .dt.tz_convert("America/New_York")
        .dt.date
        .iloc[0]
    )

    assert local_date == date(2026, 11, 8)

    gold_df.loc[0, "hour_date"] = local_date

    with pytest.raises(ValueError, match="UTC"):
        validate_gold_values(gold_df)

@pytest.mark.parametrize(
    "offset",
    [
        pd.Timedelta(minutes=17),
        pd.Timedelta(seconds=30),
        pd.Timedelta(milliseconds=1),
    ],
)
def test_hour_start_not_aligned(gold_df, offset):
    """Rejette les horodatages non alignés sur l'heure."""

    gold_df.loc[0, "hour_start"] = (
        gold_df.loc[0, "hour_start"] + offset
    )

    with pytest.raises(
        ValueError,
        match="heure entière",
    ):
        validate_gold_values(gold_df)