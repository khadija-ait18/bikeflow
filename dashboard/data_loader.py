
"""Chargement des données historiques pour le dashboard BikeFlow."""

from pathlib import Path

import pandas as pd

import json


def load_gold_hourly(file_path: str | Path) -> pd.DataFrame:
    """Charge un fichier Parquet Gold fourni par M2."""

    path = Path(file_path)

    if not path.is_file():
        raise FileNotFoundError(
            f"Fichier Gold introuvable : {path}"
        )

    return pd.read_parquet(path, engine="pyarrow")



GOLD_SCHEMA_PATH = (
    Path(__file__).resolve().parents[1]
    / "contracts"
    / "gold.hourly"
    / "schema.json"
)


def validate_gold_columns(df: pd.DataFrame) -> None:
    """Vérifie la présence des colonnes obligatoires du contrat Gold."""

    with GOLD_SCHEMA_PATH.open(encoding="utf-8") as file:
        schema = json.load(file)

    required_columns = set(schema["required"])
    missing_columns = required_columns - set(df.columns)

    if missing_columns:
        raise ValueError(
            "Colonnes Gold manquantes : "
            + ", ".join(sorted(missing_columns))
        )


def validate_gold_values(df: pd.DataFrame) -> None:
    """Vérifie les valeurs essentielles au dashboard."""

    validate_gold_columns(df)

    required_fields = [
        "station_id",
        "hour_start",
        "hour_local",
        "departures",
        "arrivals",
    ]

    for column in required_fields:
        if df[column].isna().any():
            raise ValueError(
                f"Valeurs nulles interdites : {column}"
            )

    if not df["station_id"].map(
        lambda value: isinstance(value, str) and bool(value.strip())
    ).all():
        raise ValueError(
            "station_id doit être une chaîne non vide"
        )

    dtype = df["hour_start"].dtype

    if (
        not isinstance(dtype, pd.DatetimeTZDtype)
        or str(dtype.tz) != "UTC"
    ):
        raise ValueError(
            "hour_start doit être un timestamp UTC"
        )

    for column in ["departures", "arrivals"]:
        if not pd.api.types.is_integer_dtype(df[column]):
            raise ValueError(
                f"{column} doit contenir des entiers"
            )

        if (df[column] < 0).any():
            raise ValueError(
                f"Valeurs négatives interdites : {column}"
            )


def validate_gold_keys(df: pd.DataFrame) -> None:
    """Vérifie l'unicité des clés du contrat Gold."""

    validate_gold_columns(df)

    key_columns = ["station_id", "hour_start"]

    if df.duplicated(subset=key_columns).any():
        raise ValueError(
            "Clés Gold dupliquées : station_id, hour_start"
        )


def load_validated_gold_hourly(
    file_path: str | Path,
) -> pd.DataFrame:
    """Charge les données Gold et applique les contrôles M4."""

    df = load_gold_hourly(file_path)

    validate_gold_values(df)
    validate_gold_keys(df)

    return df

