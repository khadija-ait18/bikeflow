"""Tables de correspondance des stations (trajets ↔ GBFS) : chemins et lecture. Propriétaire : M2.

- reference/station_mapping.csv : versionnée, identifiants et attributs GBFS, aucun compte de trajets ;
- data/reference/station_mapping_AAAAMM.csv : locale, avec les comptes et mesures tirés des trajets.

Les deux sont produites par make station-mapping MONTH=AAAAMM. Colonnes : docs/station_mapping.md.
"""
from __future__ import annotations

from pathlib import Path

STATION_MAPPING = Path(__file__).resolve().parents[1] / "reference" / "station_mapping.csv"

# À lire en texte : comme nombre, « 6131.10 » deviendrait « 6131.1 » et les station_id GBFS à
# 19 chiffres perdraient leurs derniers chiffres.
TEXT_COLUMNS = ("trip_station_id", "gbfs_station_id", "gbfs_short_name", "gbfs_region_id",
                "nearest_gbfs_short_name", "source_month")


def local_station_mapping(data_dir: Path, month: str) -> Path:
    """Table détaillée du mois, avec les comptes de trajets (jamais dans git)."""
    return data_dir / "reference" / f"station_mapping_{month}.csv"


def read_station_mapping(path: Path = STATION_MAPPING):
    """Table versionnée (par défaut) ou locale : DataFrame pandas, identifiants en texte."""
    import pandas as pd
    return pd.read_csv(path, dtype={**{c: "string" for c in TEXT_COLUMNS}, "gbfs_capacity": "Int64"})
