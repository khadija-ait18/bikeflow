"""Table de correspondance des stations : fichier versionné et génération sur des trajets fictifs."""
import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from lakehouse.schemas import RAW_TRIP_COLUMNS, RAW_TRIPS  # noqa: E402
from lakehouse.stations import STATION_MAPPING, read_station_mapping  # noqa: E402
from scripts.make_station_mapping import (COLUMNS, PUBLIC_COLUMNS, build_mapping,  # noqa: E402
                                          public_mapping, station_kind, station_stats)


def test_versioned_file_is_small_and_consistent():
    assert STATION_MAPPING.stat().st_size < 1_000_000
    m = read_station_mapping()
    # liste écrite en toutes lettres : aucune colonne tirée des trajets ne doit entrer dans git
    assert list(m.columns) == PUBLIC_COLUMNS == [
        "trip_station_id", "match_method", "gbfs_station_id", "gbfs_short_name", "gbfs_name",
        "gbfs_lat", "gbfs_lon", "gbfs_capacity", "source_month", "gbfs_last_updated"]
    assert m["trip_station_id"].is_monotonic_increasing      # pas un classement par trafic
    assert m["trip_station_id"].notna().all() and m["trip_station_id"].is_unique
    assert m["source_month"].nunique() == 1 and m["gbfs_last_updated"].nunique() == 1
    # identifiants restés en texte : égalité exacte, zéro final compris
    exact = m[m["match_method"] == "short_name"]
    assert (exact["trip_station_id"] == exact["gbfs_short_name"]).all()
    assert m["trip_station_id"].str.fullmatch(r"\d{4}\.\d0").any()


def test_mapping_cardinality():
    """Un identifiant historique → au plus une station GBFS ; l'inverse n'est pas garanti."""
    m = read_station_mapping()
    assert m["trip_station_id"].is_unique
    matched = m[m["match_method"].notna()]
    assert matched["gbfs_station_id"].notna().all()
    assert m.loc[m["match_method"].isna(), "gbfs_station_id"].isna().all()
    # côté GBFS, station_id et short_name se correspondent un à un
    assert (matched.groupby("gbfs_station_id")["gbfs_short_name"].nunique() == 1).all()
    assert (matched.groupby("gbfs_short_name")["gbfs_station_id"].nunique() == 1).all()
    # station GBFS partagée : un seul identifiant exact, les autres viennent du repli par nom
    shared = matched[matched["gbfs_station_id"].duplicated(keep=False)]
    exact = shared["match_method"].eq("short_name").groupby(shared["gbfs_station_id"]).sum()
    assert (exact == 1).all()


def test_join_rule_gives_one_row_per_station():
    """Règle de contracts/README.md : agréger par station GBFS avant de joindre MongoDB."""
    m = read_station_mapping()
    gold = m[["trip_station_id"]].rename(columns={"trip_station_id": "station_id"}).assign(departures=1)
    g = gold.merge(m, left_on="station_id", right_on="trip_station_id", how="left", validate="many_to_one")
    assert len(g) == len(gold)
    g["station_key"] = g["gbfs_station_id"].fillna(g["station_id"])
    by_station = g.groupby("station_key", as_index=False)["departures"].sum()
    # ni doublon ni perte : une ligne par station GBFS ou identifiant sans correspondance
    assert len(by_station) == m["gbfs_station_id"].nunique() + m["gbfs_station_id"].isna().sum()
    assert by_station["departures"].sum() == len(gold)


@pytest.mark.parametrize("station_id,kind", [
    ("6131.10", "nyc"), ("5303.06_", "nyc"), ("JC013", "jersey_city"), ("HB101", "hoboken"),
    ("SYS016", "internal"), ("Shop Morgan", "internal"), ("1234.56", "internal")])
def test_station_kind(station_id, kind):
    assert station_kind(station_id) == kind


def test_mapping_from_trips(spark):
    def trip(start, end):
        """start et end : (identifiant, nom, latitude)."""
        return ("1", "classic_bike", "2026-11-03 08:00:00.000", "2026-11-03 08:15:00.000",
                start[1], start[0], end[1], end[0], start[2], "-73.99", end[2], "-73.99", "member")

    a, b = ("6131.10", "Rue A", "40.75"), ("6517.08_", "Rue B", "40.76")
    moved, off_station = ("7000.01", "Rue C", "40.77"), (None, None, "40.70")
    raw = spark.createDataFrame([trip(a, b), trip(a, moved), trip(b, a), trip(off_station, a)], RAW_TRIPS)
    assert raw.columns == RAW_TRIP_COLUMNS

    def station(uid, short, name, lat):
        return {"station_id": uid, "short_name": short, "name": name, "lat": lat, "lon": -73.99,
                "capacity": 20, "region_id": "71"}

    payload = {"last_updated": 1798300800, "data": {"stations": [
        station("1929504694747056164", "6131.10", "Rue A", 40.75),
        station("uuid-b", "6517.08", "Rue B", 40.76),
        station("uuid-c", "7000.02", "Rue D", 40.771)]}}
    m = build_mapping(station_stats(raw), payload, "202611")
    assert list(m.columns) == COLUMNS
    assert m["trip_station_id"].tolist() == ["6131.10", "6517.08_", "7000.01"]   # par volume
    rows = m.set_index("trip_station_id")

    exact = rows.loc["6131.10"]
    assert (exact["match_method"], exact["gbfs_station_id"]) == ("short_name", "1929504694747056164")
    assert (exact["n_departures"], exact["n_arrivals"], exact["n_trips"]) == (2, 2, 4)
    assert exact["distance_m"] == 0

    by_name = rows.loc["6517.08_"]
    assert (by_name["match_method"], by_name["gbfs_short_name"]) == ("name", "6517.08")

    unmatched = rows.loc["7000.01"]
    assert not unmatched["matched"] and unmatched["match_method"] is None
    assert unmatched["nearest_gbfs_short_name"] == "7000.02"
    assert unmatched["nearest_distance_m"] == pytest.approx(111, abs=1)

    public = public_mapping(m)
    assert list(public.columns) == PUBLIC_COLUMNS and len(public) == 3
