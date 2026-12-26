"""Contrats M2 (silver.trips, gold.hourly) : exemples, échantillons et alignement avec Spark."""
import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ["silver.trips", "gold.hourly"]
SAMPLES = ROOT / "contracts" / "samples"
LAG_HOURS = (1, 24, 168)


def validator(name: str) -> Draft202012Validator:
    schema = json.loads((ROOT / "contracts" / name / "schema.json").read_text())
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


@pytest.mark.parametrize("name", CONTRACTS)
def test_contract_folder_is_complete(name):
    d = ROOT / "contracts" / name
    for f in ("schema.json", "valid.json", "invalid.json", "sample.jsonl", "README.md"):
        assert (d / f).is_file(), f"{name}/{f} manquant"


@pytest.mark.parametrize("name", CONTRACTS)
def test_valid_example_is_accepted(name):
    doc = json.loads((ROOT / "contracts" / name / "valid.json").read_text())
    errors = list(validator(name).iter_errors(doc))
    assert not errors, [e.message for e in errors]


@pytest.mark.parametrize("name", CONTRACTS)
def test_invalid_example_is_rejected(name):
    doc = json.loads((ROOT / "contracts" / name / "invalid.json").read_text())
    errors = list(validator(name).iter_errors(doc))
    assert errors, "invalid.json est accepté par le schéma"
    assert "$comment" in doc, "invalid.json doit expliquer pourquoi dans $comment"
    # le rejet ne doit pas venir de $comment lui-même
    assert all(list(e.path)[:1] != ["$comment"] for e in errors)


@pytest.mark.parametrize("name", CONTRACTS)
def test_sample_jsonl_rows_are_valid(name):
    v = validator(name)
    lines = (ROOT / "contracts" / name / "sample.jsonl").read_text().splitlines()
    assert 0 < len(lines) <= 50
    for i, line in enumerate(lines, 1):
        errors = list(v.iter_errors(json.loads(line)))
        assert not errors, f"ligne {i} : {[e.message for e in errors]}"


def _ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def test_silver_sample_business_rules():
    rows = [json.loads(l) for l in (ROOT / "contracts/silver.trips/sample.jsonl").read_text().splitlines()]
    ids = [r["trip_id"] for r in rows]
    assert len(ids) == len(set(ids)), "trip_id doit être unique"
    for r in rows:
        dur = (_ts(r["end_time"]) - _ts(r["start_time"])).total_seconds()
        assert dur >= 0 and r["duration_s"] == round(dur), r["trip_id"]
        assert r["start_date"] == r["start_time"][:10], "start_date = date UTC de start_time"


@pytest.mark.parametrize("name,col", [("silver.trips", "start_date"), ("gold.hourly", "hour_date")])
def test_partition_column_is_documented(name, col):
    """La colonne de partitionnement est requise par le schéma et annoncée dans le README."""
    d = ROOT / "contracts" / name
    assert col in json.loads((d / "schema.json").read_text())["required"]
    line = next(l for l in (d / "README.md").read_text().splitlines() if l.startswith("| **Partitionnement**"))
    assert f"`{col}`" in line and "aucun" not in line


@pytest.mark.parametrize("name,struct", [("silver.trips", "SILVER_TRIPS"), ("gold.hourly", "GOLD_HOURLY")])
def test_spark_schema_matches_contract(name, struct):
    """Les colonnes de lakehouse/schemas.py suivent le contrat (mêmes noms, même nullité)."""
    pytest.importorskip("pyspark")
    from lakehouse import schemas
    schema = json.loads((ROOT / "contracts" / name / "schema.json").read_text())
    st = getattr(schemas, struct)
    assert [f.name for f in st.fields] == schema["required"]
    for f in st.fields:
        prop = schema["properties"][f.name]
        if "$ref" in prop:
            prop = schema["$defs"][prop["$ref"].split("/")[-1]]
        json_nullable = "null" in (prop["type"] if isinstance(prop["type"], list) else [prop["type"]])
        assert f.nullable == json_nullable, f.name


# --- Échantillon réel gold.hourly (contracts/samples/) pour M3 -----------------------------

@pytest.fixture(scope="module")
def gold_sample():
    pq = pd.read_parquet(SAMPLES / "gold_hourly_sample.parquet")
    csv = pd.read_csv(SAMPLES / "gold_hourly_sample.csv", dtype={"station_id": str})
    return pq, csv


def test_gold_samples_are_small():
    for f in ("gold_hourly_sample.parquet", "gold_hourly_sample.csv"):
        assert (SAMPLES / f).stat().st_size < 1_000_000, f


def test_gold_sample_shape_and_key(gold_sample):
    pq, csv = gold_sample
    assert len(pq) == len(csv) == 5 * 14 * 24
    assert pq["station_id"].nunique() == 5
    assert not pq.duplicated(["station_id", "hour_start"]).any(), "clé (station_id, hour_start) non unique"
    assert str(pq["hour_start"].dt.tz) == "UTC"
    assert (pd.to_datetime(pq["hour_date"]).dt.date == pq["hour_start"].dt.date).all(), "hour_date = date UTC"
    # grille dense : 336 heures consécutives par station
    for _, g in pq.groupby("station_id"):
        assert (g["hour_start"].sort_values().diff().dropna() == pd.Timedelta(hours=1)).all()
    assert pq[["temperature", "precipitation"]].isna().all().all(), "météo pas encore jointe"


def test_gold_sample_rows_follow_schema(gold_sample):
    _, csv = gold_sample
    v = validator("gold.hourly")
    docs = json.loads(csv.to_json(orient="records"))
    for d in docs:
        errors = list(v.iter_errors(d))
        assert not errors, (d, [e.message for e in errors])


def test_gold_sample_lags_are_consistent(gold_sample):
    pq, _ = gold_sample
    for _, g in pq.groupby("station_id"):
        g = g.set_index("hour_start").sort_index()
        for k in ("departures", "arrivals"):
            for h in LAG_HOURS:
                shifted = g[k].shift(freq=pd.Timedelta(hours=h))
                both = g[f"{k}_lag_{h}h"].to_frame("lag").join(shifted.rename("real"), how="inner")
                assert len(both) > 0
                assert (both["lag"] == both["real"]).all(), f"{k}_lag_{h}h incohérent"


def test_gold_sample_hour_local_matches_utc(gold_sample):
    pq, _ = gold_sample
    local = pq["hour_start"].dt.tz_convert("America/New_York")
    expected = local.map(lambda t: t.isoformat())
    assert (pq["hour_local"] == expected).all()
