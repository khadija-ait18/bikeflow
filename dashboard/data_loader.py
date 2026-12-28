
"""Chargement des données historiques pour le dashboard BikeFlow."""

import json
from datetime import date
from pathlib import Path

import pandas as pd


GOLD_SCHEMA_PATH = (
    Path(__file__).resolve().parents[1]
    / "contracts"
    / "gold.hourly"
    / "schema.json"
)


def load_gold_hourly(file_path: str | Path) -> pd.DataFrame:
    """Charge un fichier Parquet Gold fourni par M2."""

    path = Path(file_path)

    if not path.is_file():
        raise FileNotFoundError(
            f"Fichier Gold introuvable : {path}"
        )

    return pd.read_parquet(path, engine="pyarrow")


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

    # Vérification des valeurs obligatoires
    required_fields = [
        "station_id",
        "hour_start",
        "hour_local",
        "departures",
        "arrivals",
        "hour_date",
    ]

    for column in required_fields:
        if df[column].isna().any():
            raise ValueError(
                f"Valeurs nulles interdites : {column}"
            )

    # Vérification des identifiants des stations
    if not df["station_id"].map(
        lambda value: isinstance(value, str) and bool(value.strip())
    ).all():
        raise ValueError(
            "station_id doit être une chaîne non vide"
        )

    # Vérification du fuseau horaire UTC
    dtype = df["hour_start"].dtype

    if (
        not isinstance(dtype, pd.DatetimeTZDtype)
        or str(dtype.tz) != "UTC"
    ):
        raise ValueError(
            "hour_start doit être un timestamp UTC"
        )

    # Vérifier la granularité horaire du contrat Gold.
    if not df["hour_start"].eq(
        df["hour_start"].dt.floor("h")
    ).all():
        raise ValueError(
            "hour_start doit correspondre à une heure entière"
        )

    # Vérification du type de la colonne hour_date
    if not df["hour_date"].map(
        lambda value: type(value) is date
    ).all():
        raise ValueError(
            "hour_date doit contenir des dates"
        )

    # Vérification de la cohérence avec la date UTC
    if not df["hour_date"].eq(
        df["hour_start"].dt.date
    ).all():
        raise ValueError(
            "hour_date doit correspondre à la date UTC de hour_start"
        )

    # Vérification des nombres de départs et d'arrivées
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