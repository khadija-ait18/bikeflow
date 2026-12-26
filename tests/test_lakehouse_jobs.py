"""Jobs Bronze et Silver de bout en bout sur un petit mois fictif (tables dans un dossier temporaire)."""
import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from jsonschema import Draft202012Validator  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse.bronze.ingest_trips import ingest  # noqa: E402
from lakehouse.gold.hourly_transform import build_hourly  # noqa: E402
from lakehouse.jobs import (bronze_trips, month_arg, month_bounds_utc, raw_month_dir,  # noqa: E402
                            reports_dir, silver_rejected, silver_trips, spark_session)
from lakehouse.schemas import BRONZE_TRIPS, RAW_TRIP_COLUMNS, SILVER_TRIPS  # noqa: E402
from lakehouse.silver.build_trips import build  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
NOV, OCT = "202611", "202610"
SHA = "a" * 64


def trip(ride_id, start="2026-11-03 08:00:00.000", end="2026-11-03 08:15:00.000", **kw):
    row = dict(zip(RAW_TRIP_COLUMNS, [
        ride_id, "classic_bike", start, end, "Station A", "6131.10", "Station B", "5303.06_",
        "40.75", "-73.99", "40.76", "-73.98", "member"]))
    return {**row, **kw}


# Trajets conformes de novembre, dont les cas limites du mois et du changement d'heure
GOOD = [
    trip("1000000001"),
    trip("1000000002", start_station_id=" Shop Morgan ", end_station_id="", end_lat="", end_lng=""),
    trip("1000000003", "2026-11-01 01:50:00.000", "2026-11-01 01:05:00.000"),   # arrivée en EST
    trip("1000000004", "2026-11-01 00:00:00.000", "2026-11-01 00:10:00.000"),   # 1re heure du mois
    trip("1000000005", "2026-11-30 23:59:59.000", "2026-12-01 00:10:00.000"),   # dernière heure
]
BAD = [
    (trip("2000000001", end="2026-11-05 08:00:00.000"), ["DURATION_GT_24H"]),
    (trip("2000000002", end="2026-11-03 07:00:00.000"), ["DURATION_NEGATIVE"]),
    (trip("2000000003", member_casual="subscriber"), ["MEMBER_CASUAL_INVALID"]),
    (trip("2000000004", rideable_type="", start_lat="0"), ["RIDEABLE_TYPE_INVALID", "COORD_OUT_OF_RANGE"]),
    (trip("2000000005", start="illisible"), ["TIME_NULL"]),
    (trip(""), ["TRIP_ID_NULL"]),
]


def write_month(data_dir, month, rows, header=RAW_TRIP_COLUMNS):
    """Écrit un mois comme scripts/download_trips.py : un CSV et son manifeste."""
    d = raw_month_dir(data_dir, month)
    (d / "csv").mkdir(parents=True, exist_ok=True)
    f = d / "csv" / f"{month}-part1.csv"
    with f.open("w", newline="") as out:
        w = csv.writer(out)
        w.writerow(header)
        w.writerows([r[c] for c in RAW_TRIP_COLUMNS] for r in rows)
    (d / "manifest.json").write_text(json.dumps({
        "month": month, "archive": {"sha256": SHA}, "csv_total_data_rows": len(rows),
        "csv_files": [{"name": f.name, "size_bytes": f.stat().st_size}]}))


def load(spark, path):
    return spark.read.format("delta").load(path)


def ids(spark, data_dir):
    return {r["trip_id"] for r in load(spark, silver_trips(data_dir)).select("trip_id").collect()}


def run(spark, data_dir, month=NOV):
    ingest(spark, month, data_dir)
    return build(spark, month, data_dir, max_reject_rate=1.0)


@pytest.fixture(scope="module")
def loaded(spark, tmp_path_factory):
    """Mois chargé DEUX fois : (dossier, comptes après la 1re, mesures et rapport de la 2e)."""
    data = tmp_path_factory.mktemp("lakehouse")
    write_month(data, NOV, GOOD + [GOOD[0]] + [r for r, _ in BAD])   # avec un doublon

    def counts():
        return {p.__name__: load(spark, p(data)).count()
                for p in (bronze_trips, silver_trips, silver_rejected)}

    run(spark, data)
    first = counts()
    bronze, silver = ingest(spark, NOV, data), build(spark, NOV, data, max_reject_rate=1.0)
    return data, first, counts(), bronze, silver


def test_month_bounds_follow_new_york():
    assert month_bounds_utc(NOV) == (datetime(2026, 11, 1, 4, tzinfo=timezone.utc),
                                     datetime(2026, 12, 1, 5, tzinfo=timezone.utc))
    assert month_bounds_utc("202612")[1] == datetime(2027, 1, 1, 5, tzinfo=timezone.utc)


def test_common_session_forces_utc(spark):
    key = "spark.sql.session.timeZone"
    assert spark.conf.get(key) == "UTC"
    # Le code commun impose UTC lui-même, sans compter sur spark-defaults.conf
    spark.conf.set(key, "America/New_York")
    try:
        assert spark_session("test_utc").conf.get(key) == "UTC"
    finally:
        spark.conf.set(key, "UTC")


@pytest.mark.parametrize("month,local_day,utc_day,utc_hour", [
    (OCT, "2026-10-15", "2026-10-16", 3),   # heure d'été, UTC−4
    (NOV, "2026-11-10", "2026-11-11", 4),   # heure d'hiver, UTC−5
])
def test_late_evening_trip_gets_utc_dates(spark, tmp_path, month, local_day, utc_day, utc_hour):
    """Départ à 23 h 30 à New York : start_date (Silver) et hour_date (Gold) sont au lendemain."""
    write_month(tmp_path, month, [
        trip("4000000001", f"{local_day} 23:30:00.000", f"{local_day} 23:45:00.000")])
    run(spark, tmp_path, month)
    silver = load(spark, silver_trips(tmp_path))
    # Instants comparés en secondes Unix : en texte, une session mal réglée masquerait son décalage
    hour = int(datetime.fromisoformat(f"{utc_day}T{utc_hour:02d}:00:00+00:00").timestamp())
    row = silver.select(F.unix_seconds("start_time"), F.col("start_date").cast("string")).first()
    assert tuple(row) == (hour + 30 * 60, utc_day)

    stations = spark.createDataFrame([("6131.10",)], "station_id string")
    hourly = build_hourly(silver, stations, f"{local_day} 00:00:00", f"{utc_day} 23:00:00")
    rows = (hourly.where("departures > 0")
            .select(F.unix_seconds("hour_start"), F.col("hour_date").cast("string"),
                    "hour_local", "departures").collect())
    assert [tuple(r) for r in rows] == [
        (hour, utc_day, f"{local_day}T23:00:00-0{utc_hour + 1}:00", 1)]


@pytest.mark.parametrize("bad", ["202613", "2026-11", "", "202611' OR 1=1"])
def test_month_argument_is_validated(bad):
    with pytest.raises(argparse.ArgumentTypeError):
        month_arg(bad)


def test_bronze_schema_and_raw_values(spark, loaded):
    data = loaded[0]
    df = load(spark, bronze_trips(data))
    assert [(f.name, f.dataType) for f in df.schema] == [(f.name, f.dataType) for f in BRONZE_TRIPS]
    assert all(t == "string" for c, t in df.dtypes if c in RAW_TRIP_COLUMNS)
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{bronze_trips(data)}`").first()
    assert detail["partitionColumns"] == ["_ingest_month"]
    row = df.where("ride_id = '1000000002'").first()
    assert row["start_station_id"] == " Shop Morgan "          # aucune normalisation en Bronze
    assert row["end_station_id"] is None                       # champ vide du CSV
    assert (row["_source_file"], row["_ingest_month"], row["_manifest_sha256"]) == (
        f"{NOV}-part1.csv", NOV, SHA)
    assert row["_ingest_ts"] is not None


def test_two_runs_give_same_counts(loaded):
    _, first, second, bronze, silver = loaded
    assert first == second == {"bronze_trips": 12, "silver_trips": 5, "silver_rejected": 6}
    assert bronze["lignes_ecrites"] == 12
    assert (silver["lignes_inserees"], silver["lignes_mises_a_jour"], silver["lignes_supprimees"]) == (0, 5, 0)


def test_report_balances_and_is_written(loaded):
    data, *_, report = loaded
    assert report["lignes_lues"] == 12
    assert report["lignes_lues"] == (report["lignes_ecrites"] + report["lignes_rejetees"]
                                     + report["doublons_ecartes"])
    assert report["doublons_ecartes"] == 1
    assert sum(report["rejets_par_regle"].values()) == 7       # une ligne enfreint deux règles
    files = sorted(reports_dir(data).glob("*.json"))
    assert len(files) == 2, "un rapport par exécution"
    saved = json.loads(files[-1].read_text())
    assert saved["lignes_ecrites"] == 5 and saved["duree_s"] > 0


def test_rejected_rows_keep_raw_line_and_rules(spark, loaded):
    rows = load(spark, silver_rejected(loaded[0])).collect()
    got = {r["ride_id"]: r["rules"] for r in rows}
    assert got == {(r["ride_id"] or None): rules for r, rules in BAD}
    assert {r["started_at"] for r in rows if r["ride_id"] == "2000000005"} == {"illisible"}


def test_silver_rows_follow_contract(spark, loaded):
    df = load(spark, silver_trips(loaded[0]))
    assert [(f.name, f.dataType, f.nullable) for f in df.schema] == [
        (f.name, f.dataType, f.nullable) for f in SILVER_TRIPS]
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{silver_trips(loaded[0])}`").first()
    assert detail["partitionColumns"] == ["start_date"]
    validator = Draft202012Validator(json.loads((ROOT / "contracts/silver.trips/schema.json").read_text()))
    out = df
    for c in ("start_time", "end_time"):
        out = out.withColumn(c, F.date_format(c, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
    for c in ("ingest_date", "start_date"):
        out = out.withColumn(c, F.col(c).cast("string"))
    docs = [r.asDict() for r in out.collect()]
    assert len(docs) == 5
    for d in docs:
        errors = [e.message for e in validator.iter_errors(d)]
        assert not errors, (d["trip_id"], errors)
        assert d["start_date"] == d["start_time"][:10]
    by_id = {d["trip_id"]: d for d in docs}
    assert by_id["1000000003"]["duration_s"] == 15 * 60        # heure répétée corrigée
    assert by_id["1000000005"]["start_date"] == "2026-12-01"   # date UTC, pas locale


def test_republished_archive_removes_trips_of_this_month_only(spark, tmp_path):
    # Octobre : 23 h 30 le 31 à New York = 2026-11-01T03:30Z, même start_date que novembre.
    # Son fichier contient aussi un trajet parti en novembre, qu'aucun autre fichier ne livre.
    october = [trip("3000000001", "2026-10-31 23:30:00.000", "2026-10-31 23:40:00.000"),
               trip("3000000002", "2026-11-01 00:30:00.000", "2026-11-01 00:40:00.000")]
    write_month(tmp_path, OCT, october)
    write_month(tmp_path, NOV, GOOD)
    run(spark, tmp_path, OCT)
    run(spark, tmp_path)
    oct_ids = {r["ride_id"] for r in october}
    good_ids = {r["ride_id"] for r in GOOD}
    assert ids(spark, tmp_path) == oct_ids | good_ids

    # Republication : …001 et les deux trajets de bord retirés, …002 devient non conforme
    write_month(tmp_path, NOV, [{**GOOD[1], "member_casual": "x"}, GOOD[2]])
    report = run(spark, tmp_path)
    assert report["lignes_supprimees"] == 4
    assert ids(spark, tmp_path) == oct_ids | {"1000000003"}
    months = load(spark, bronze_trips(tmp_path)).groupBy("_ingest_month").count().collect()
    assert {r["_ingest_month"]: r["count"] for r in months} == {OCT: 2, NOV: 2}


def test_failed_checks_leave_tables_unchanged(spark, tmp_path):
    write_month(tmp_path, NOV, GOOD)
    run(spark, tmp_path)

    # plus de 1 % de rejets (seuil par défaut) : rapport écrit, Silver intact
    write_month(tmp_path, NOV, [BAD[0][0], GOOD[0]])
    ingest(spark, NOV, tmp_path)
    with pytest.raises(SystemExit, match="seuil"):
        build(spark, NOV, tmp_path)
    last = json.loads(sorted(reports_dir(tmp_path).glob("*.json"))[-1].read_text())
    assert last["statut"] == "echec" and last["rejets_par_regle"]["DURATION_GT_24H"] == 1
    assert len(ids(spark, tmp_path)) == 5

    # mois absent de Bronze : refus plutôt que suppression du mois
    with pytest.raises(SystemExit, match="aucune ligne Bronze"):
        build(spark, OCT, tmp_path)

    # colonnes permutées, puis nombre de lignes différent du manifeste : Bronze intact
    write_month(tmp_path, NOV, GOOD, header=RAW_TRIP_COLUMNS[::-1])
    with pytest.raises(SystemExit, match="en-tête"):
        ingest(spark, NOV, tmp_path)
    write_month(tmp_path, NOV, GOOD)
    manifest = raw_month_dir(tmp_path, NOV) / "manifest.json"
    manifest.write_text(manifest.read_text().replace('"csv_total_data_rows": 5', '"csv_total_data_rows": 6'))
    with pytest.raises(SystemExit, match="annoncées"):
        ingest(spark, NOV, tmp_path)
    assert load(spark, bronze_trips(tmp_path)).count() == 2
